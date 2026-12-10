<?php

declare(strict_types=1);

namespace Owner888\Server\Http\Http2;

use Closure;
use Fiber;
use Owner888\Async\AbortError;
use Owner888\Async\Loop;
use Owner888\Async\Mutex;
use Owner888\Http\Http2\HpackDecoder;
use Owner888\Http\Http2\HpackEncoder;
use Owner888\Http\HttpError;
use Owner888\Server\Connection;
use Owner888\Server\Http\ProtocolException;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\RequestBody;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use Owner888\Server\ServerError;
use Throwable;

/** One reader per TCP connection; independent Fibers for request streams. */
final class Session
{
    private readonly HpackDecoder $decoder;
    private readonly bool $metadataCacheSupported;
    private readonly HpackEncoder $encoder;
    private readonly Mutex $writes;
    /** @var array<int, string> Bounded cache of stateless HPACK blocks for common JSON responses. */
    private array $jsonHeaderBlocks = [];
    /** @var ?list<array{string,string}> Exact decoded header list for one validated, bodyless request. */
    private ?array $lastRequestFields = null;
    /** @var ?array{string,string,array<string,list<string>>,?int,string,string,array} */
    private ?array $lastRequestMetadata = null;
    /** @var array<int, Stream> */
    private array $streams = [];
    private int $lastStream = 0;
    private int $activeHandlers = 0;
    /** @var list<Fiber> Suspended, request-free handlers owned by this connection. */
    private array $idleHandlers = [];
    private int $sendWindow = Frame::INITIAL_WINDOW;
    private int $receiveWindow = Frame::INITIAL_WINDOW;
    private int $initialSendWindow = Frame::INITIAL_WINDOW;
    private bool $closing = false;

    /** @param Closure(Request, ResponseWriter): void $handler */
    public function __construct(
        private readonly Connection $connection,
        private readonly ServerConfig $config,
        private readonly Closure $handler,
        private readonly Closure $onError,
    ) {
        $this->decoder = new HpackDecoder();
        // Earlier php-http releases remain functional without the metadata optimization.
        $this->metadataCacheSupported = method_exists($this->decoder, 'lastBlockIsReusable');
        $this->encoder = new HpackEncoder(huffman: false);
        $this->writes = new Mutex();
    }

    public function run(): void
    {
        try {
            if ($this->connection->readExact(strlen(Frame::PREFACE), $this->config->headerTimeout) !== Frame::PREFACE) {
                return;
            }
            $this->send(Frame::encode(Frame::SETTINGS, 0, 0, pack('nNnN', 3, $this->config->maxConcurrentStreams, 6, $this->config->maxHeaderBytes)));
            $first = Frame::read($this->connection, $this->config->headerTimeout);
            if ($first->type !== Frame::SETTINGS || $first->has(Frame::ACK)) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Expected initial SETTINGS');
            }
            $this->settings($first);
            while (!$this->closing && $this->connection->isOpen()) {
                $this->connection->idle = $this->streams === [];
                $frame = Frame::read($this->connection, $this->config->idleTimeout);
                $this->connection->idle = false;
                try {
                    $this->handle($frame);
                } catch (Http2Error $e) {
                    if ($e->streamId === 0) {
                        throw $e;
                    }
                    $this->reset($e->streamId, $e->getCode());
                }
            }
        } catch (Http2Error $e) {
            try {
                $this->send(Frame::encode(Frame::GOAWAY, 0, 0, pack('NN', $this->lastStream, $e->getCode())));
            } catch (Throwable) {
                // The peer may have disconnected.
            }
        } catch (AbortError|ServerError) {
            // Timeout or EOF; the connection owner closes the underlying socket.
        } catch (Throwable $e) {
            ($this->onError)($e, null);
        } finally {
            $this->closing = true;
            foreach ($this->streams as $stream) {
                $stream->cancel('HTTP/2 connection closed');
            }
            $this->streams = [];
            $idle = $this->idleHandlers;
            $this->idleHandlers = [];
            foreach ($idle as $fiber) {
                $fiber->resume(null);
            }
        }
    }

    private function handle(Frame $frame): void
    {
        $id = $frame->streamId;
        switch ($frame->type) {
            case Frame::SETTINGS:
                $this->settings($frame);
                break;
            case Frame::HEADERS:
                $this->headers($frame);
                break;
            case Frame::DATA:
                $this->data($frame);
                break;
            case Frame::WINDOW_UPDATE:
                $this->windowUpdate($frame);
                break;
            case Frame::PING:
                if ($id !== 0 || strlen($frame->payload) !== 8) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid PING');
                }
                if (!$frame->has(Frame::ACK)) {
                    $this->send(Frame::encode(Frame::PING, Frame::ACK, 0, $frame->payload));
                }
                break;
            case Frame::RST_STREAM:
                if ($id === 0 || $id > $this->lastStream || strlen($frame->payload) !== 4) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid RST_STREAM');
                }
                $this->remove($id, 'Peer reset stream');
                break;
            case Frame::GOAWAY:
                if ($id !== 0 || strlen($frame->payload) < 8) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid GOAWAY');
                }
                $this->closing = true;
                break;
            case Frame::PRIORITY:
                if ($id === 0 || strlen($frame->payload) !== 5) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid PRIORITY');
                }
                break;
            case Frame::CONTINUATION:
            case Frame::PUSH_PROMISE:
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Unexpected frame');
        }
    }

    private function settings(Frame $frame): void
    {
        $length = strlen($frame->payload);
        if ($frame->streamId !== 0 || $length % 6 !== 0 || ($frame->has(Frame::ACK) && $length !== 0)) {
            throw new Http2Error(Http2Error::FRAME_SIZE_ERROR, 'Invalid SETTINGS');
        }
        if ($frame->has(Frame::ACK)) {
            return;
        }
        for ($i = 0; $i < $length; $i += 6) {
            $setting = unpack('nid/Nvalue', $frame->payload, $i);
            $value = $setting['value'];
            if ($setting['id'] === 2 && $value > 1) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid ENABLE_PUSH');
            }
            if ($setting['id'] === 4) {
                if ($value > Frame::MAX_WINDOW) {
                    throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Invalid initial window');
                }
                $delta = $value - $this->initialSendWindow;
                $this->initialSendWindow = $value;
                foreach ($this->streams as $stream) {
                    $stream->sendWindow += $delta;
                    if ($stream->sendWindow > Frame::MAX_WINDOW) {
                        throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Stream window overflow');
                    }
                    $stream->wakeWindow();
                }
            }
            if ($setting['id'] === 5 && ($value < Frame::MAX_FRAME_SIZE || $value > 16777215)) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid maximum frame size');
            }
            // The encoder uses only the static table and frames never exceed the default maximum.
        }
        $this->send(Frame::encode(Frame::SETTINGS, Frame::ACK, 0));
    }

    private function headers(Frame $frame): void
    {
        $id = $frame->streamId;
        if ($id === 0 || ($id & 1) === 0) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid client stream');
        }
        $block = $frame->unpadded();
        if ($frame->has(Frame::PRIORITY_FLAG)) {
            if (strlen($block) < 5) {
                throw new Http2Error(Http2Error::FRAME_SIZE_ERROR, 'Invalid HEADERS priority');
            }
            $block = substr($block, 5);
        }
        $end = $frame->has(Frame::END_STREAM);
        $complete = $frame->has(Frame::END_HEADERS);
        // Ordinary HEADERS fit in one frame; only continuation reads need a deadline.
        $deadline = !$complete && $this->config->headerTimeout > 0 ? microtime(true) + $this->config->headerTimeout : 0.0;
        $continuations = 0;
        while (!$complete) {
            if (strlen($block) > $this->config->maxHeaderBytes) {
                throw new Http2Error(Http2Error::ENHANCE_YOUR_CALM, 'Header block too large');
            }
            if (++$continuations > 128 || ($deadline > 0 && microtime(true) >= $deadline)) {
                throw new Http2Error(Http2Error::ENHANCE_YOUR_CALM, 'Header continuation limit exceeded');
            }
            $next = Frame::read($this->connection, $deadline > 0 ? max(0.001, $deadline - microtime(true)) : 0.0);
            if ($next->type !== Frame::CONTINUATION || $next->streamId !== $id) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Expected CONTINUATION');
            }
            $block .= $next->payload;
            $complete = $next->has(Frame::END_HEADERS);
        }
        if (strlen($block) > $this->config->maxHeaderBytes) {
            throw new Http2Error(Http2Error::ENHANCE_YOUR_CALM, 'Header block too large');
        }
        try {
            $fields = $this->decoder->decode($block);
        } catch (HttpError $e) {
            throw new Http2Error(Http2Error::COMPRESSION_ERROR, $e->getMessage());
        }

        $existing = $this->streams[$id] ?? null;
        if ($existing === null && $id <= $this->lastStream) {
            throw new Http2Error(Http2Error::STREAM_CLOSED, 'Closed stream', $id);
        }
        if ($existing === null) {
            $this->lastStream = $id;
            if ($this->activeHandlers >= $this->config->maxConcurrentStreams) {
                throw new Http2Error(Http2Error::REFUSED_STREAM, 'Stream capacity reached', $id);
            }
        }
        if ($existing !== null) {
            [$pseudo, $headers] = $this->parseFields($fields, $id);
            if (!$end || $pseudo !== [] || isset($headers['content-length'])) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid trailing headers', $id);
            }
            $existing->receive('', 0, true);
            return;
        }
        $reuse = $this->metadataCacheSupported && $this->decoder->lastBlockIsReusable();
        if ($reuse && $end && $this->lastRequestFields !== null && $fields === $this->lastRequestFields) {
            [$method, $target, $headers, $length, $path, $queryString, $query] = $this->lastRequestMetadata;
        } else {
            $this->lastRequestFields = null;
            $this->lastRequestMetadata = null;
            [$method, $target, $headers, $length, $path, $queryString, $query] = $this->requestMetadata($fields, $id, $end, $reuse);
        }
        $stream = new Stream($id, $this, $this->initialSendWindow, $length, $this->config->maxBodyBytes, $this->config->bodyTimeout);
        $stream->remoteEnded = $end;
        $this->streams[$id] = $stream;
        $this->connection->idle = false;
        $body = $end ? RequestBody::empty() : RequestBody::fromStream($stream->chunks(...), $this->config->maxBodyBytes);
        $request = new Request($method, $target, $path, $queryString, $query, '2.0', $headers, $body, $this->connection->remoteAddress, $stream->signal, $this->connection->scheme());
        $writer = new StreamWriter($this->connection, $stream, $method === 'HEAD');
        $this->dispatch($stream, $request, $writer);
    }

    /** @param list<array{string,string}> $fields @return array{string,string,array<string,list<string>>,?int,string,string,array} */
    private function requestMetadata(array $fields, int $id, bool $end, bool $reuse): array
    {
        [$pseudo, $headers] = $this->parseFields($fields, $id);
        $method = $pseudo[':method'] ?? '';
        $target = $pseudo[':path'] ?? '';
        if ($method === 'CONNECT' || !preg_match('/^[!#$%&\'*+.^_`|~0-9A-Za-z-]+$/D', $method)
            || !str_starts_with($target, '/') || strpbrk($target, " \r\n\t\0#") !== false
            || ($pseudo[':scheme'] ?? '') !== $this->connection->scheme()) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Unsupported or invalid request pseudo headers', $id);
        }
        if (isset($pseudo[':authority'])) {
            if (isset($headers['host']) && $headers['host'] !== [$pseudo[':authority']]) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Authority does not match host', $id);
            }
            $headers['host'] = [$pseudo[':authority']];
        }
        $length = null;
        if (isset($headers['content-length'])) {
            $raw = $headers['content-length'][0];
            if (count($headers['content-length']) !== 1 || !ctype_digit($raw) || strlen($raw) > 18 || (int) $raw > $this->config->maxBodyBytes) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid Content-Length', $id);
            }
            $length = (int) $raw;
        }
        if ($end && $length !== null && $length !== 0) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Missing request body', $id);
        }
        $qPos = strpos($target, '?');
        $path = $qPos === false ? $target : substr($target, 0, $qPos);
        $queryString = $qPos === false ? '' : substr($target, $qPos + 1);
        $query = [];
        if ($queryString !== '') {
            parse_str($queryString, $query);
        }
        $metadata = [$method, $target, $headers, $length, $path, $queryString, $query];
        // The decoder excludes mutating, never-indexed, sensitive and oversized blocks.
        // Compare decoded fields, not compressed bytes: dynamic HPACK indexes can change.
        // The Request, response writer, body and cancellation signal are always fresh.
        if ($reuse && $end && ($method === 'GET' || $method === 'HEAD') && $qPos === false) {
            $this->lastRequestFields = $fields;
            $this->lastRequestMetadata = $metadata;
        }
        return $metadata;
    }

    private function dispatch(Stream $stream, Request $request, StreamWriter $writer): void
    {
        // No Future is retained per request. Reuse is opt-in for handlers that clear Fiber-local state.
        ++$this->activeHandlers;
        $loop = Loop::scheduler();
        if ($this->config->streamFiberPoolSize === 0) {
            $fiber = new Fiber(fn () => $this->runHandler($stream, $request, $writer));
            $loop->defer(static fn () => $fiber->start());
            return;
        }
        $task = [$stream, $request, $writer];
        if ($this->idleHandlers !== []) {
            $fiber = array_pop($this->idleHandlers);
            $loop->defer(static fn () => $fiber->resume($task));
            return;
        }
        $fiber = new Fiber(function (array $task): void {
            while (true) {
                $this->runHandler(...$task);
                unset($task);
                if ($this->closing || count($this->idleHandlers) >= $this->config->streamFiberPoolSize) {
                    return;
                }
                $this->idleHandlers[] = Fiber::getCurrent();
                $task = Fiber::suspend();
                if ($task === null) {
                    return;
                }
            }
        });
        $loop->defer(static fn () => $fiber->start($task));
    }

    private function runHandler(Stream $stream, Request $request, StreamWriter $writer): void
    {
        try {
            $stream->signal->throwIfAborted();
            ($this->handler)($request, $writer);
            $writer->end();
            $this->finish($stream);
        } catch (Throwable $e) {
            if (!$stream->signal->aborted()) {
                ($this->onError)($e, $request);
                try {
                    if (!$writer->headersSent()) {
                        $writer->text($e instanceof ProtocolException ? $e->getMessage() : 'Internal Server Error', $e instanceof ProtocolException ? $e->statusCode : 500);
                        $this->finish($stream);
                    } else {
                        $this->reset($stream->id, Http2Error::INTERNAL_ERROR);
                    }
                } catch (Throwable) {
                    $this->connection->close('HTTP/2 response failed');
                }
            }
        } finally {
            --$this->activeHandlers;
        }
    }

    /** @param list<array{string,string}> $fields @return array{array<string,string>,array<string,list<string>>} */
    private function parseFields(array $fields, int $id): array
    {
        $pseudo = [];
        $headers = [];
        $bytes = 0;
        foreach ($fields as [$name, $value]) {
            $bytes += strlen($name) + strlen($value) + 32;
            if ($bytes > $this->config->maxHeaderBytes || $name === '' || strpbrk($value, "\r\n\0") !== false) {
                throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid header or header limit exceeded', $id);
            }
            if ($name[0] === ':') {
                if ($headers !== [] || isset($pseudo[$name]) || !in_array($name, [':method', ':scheme', ':path', ':authority'], true)) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid pseudo header', $id);
                }
                $pseudo[$name] = $value;
            } else {
                if (!preg_match('/^[!#$%&\'*+.^_`|~0-9a-z-]+$/D', $name)
                    || in_array($name, ['connection', 'keep-alive', 'proxy-connection', 'transfer-encoding', 'upgrade'], true)
                    || ($name === 'te' && strtolower(trim($value)) !== 'trailers')) {
                    throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid HTTP/2 header', $id);
                }
                $headers[$name][] = $value;
            }
        }
        return [$pseudo, $headers];
    }

    private function data(Frame $frame): void
    {
        $id = $frame->streamId;
        if ($id === 0 || ($id & 1) === 0 || $id > $this->lastStream) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'DATA on invalid stream');
        }
        $bytes = strlen($frame->payload);
        if ($bytes > $this->receiveWindow) {
            throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Connection receive window exceeded');
        }
        $this->receiveWindow -= $bytes;
        $stream = $this->streams[$id] ?? null;
        if ($stream === null) {
            $this->credit(null, $bytes);
            return;
        }
        try {
            $stream->receive($frame->unpadded(), $bytes, $frame->has(Frame::END_STREAM));
        } catch (Http2Error $e) {
            $this->credit(null, $bytes);
            throw $e;
        }
    }

    private function windowUpdate(Frame $frame): void
    {
        $id = $frame->streamId;
        if (strlen($frame->payload) !== 4) {
            throw new Http2Error(Http2Error::FRAME_SIZE_ERROR, 'Invalid WINDOW_UPDATE length');
        }
        $n = unpack('N', $frame->payload)[1] & Frame::MAX_WINDOW;
        if ($n === 0) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid WINDOW_UPDATE increment', $id);
        }
        if ($id === 0) {
            $this->sendWindow += $n;
            if ($this->sendWindow > Frame::MAX_WINDOW) {
                throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Connection send window overflow');
            }
            foreach ($this->streams as $stream) {
                $stream->wakeWindow();
            }
        } elseif (isset($this->streams[$id])) {
            $stream = $this->streams[$id];
            $stream->sendWindow += $n;
            if ($stream->sendWindow > Frame::MAX_WINDOW) {
                throw new Http2Error(Http2Error::FLOW_CONTROL_ERROR, 'Stream send window overflow', $id);
            }
            $stream->wakeWindow();
        } elseif ($id > $this->lastStream) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'WINDOW_UPDATE on idle stream');
        }
    }

    public function credit(?Stream $stream, int $n): void
    {
        if ($n === 0 || $this->closing || !$this->connection->isOpen()) {
            return;
        }
        $this->receiveWindow += $n;
        $frames = Frame::encode(Frame::WINDOW_UPDATE, 0, 0, pack('N', $n));
        if ($stream !== null && isset($this->streams[$stream->id])) {
            $stream->receiveWindow += $n;
            $frames .= Frame::encode(Frame::WINDOW_UPDATE, 0, $stream->id, pack('N', $n));
        }
        $this->send($frames);
    }

    /** @param list<array{string,string}> $headers */
    public function sendHeaders(Stream $stream, array $headers, bool $end, ?string $body = null): void
    {
        $this->sendHeaderBlock($stream, $this->encoder->encode($headers), $end, $body);
    }

    public function sendJson(Stream $stream, string $body): void
    {
        $length = strlen($body);
        $block = $this->jsonHeaderBlocks[$length] ?? null;
        if ($block === null) {
            $block = $this->encoder->encode([[':status', '200'], ['content-type', 'application/json; charset=utf-8'], ['content-length', (string) $length]]);
            if (count($this->jsonHeaderBlocks) < 64) {
                $this->jsonHeaderBlocks[$length] = $block;
            }
        }
        $this->sendHeaderBlock($stream, $block, $length === 0, $body);
        if (!$stream->localEnded) {
            $this->sendData($stream, $body, true);
        }
    }

    private function sendHeaderBlock(Stream $stream, string $block, bool $end, ?string $body): void
    {
        $stream->signal->throwIfAborted();
        $frames = '';
        $offset = 0;
        $length = strlen($block);
        do {
            $first = $offset === 0;
            $part = substr($block, $offset, Frame::MAX_FRAME_SIZE);
            $offset += strlen($part);
            $flags = ($offset === $length ? Frame::END_HEADERS : 0) | ($first && $end ? Frame::END_STREAM : 0);
            $frames .= Frame::encode($first ? Frame::HEADERS : Frame::CONTINUATION, $flags, $stream->id, $part);
        } while ($offset < $length);
        $this->writes->synchronized(function () use ($stream, $frames, $end, $body): void {
            $stream->signal->throwIfAborted();
            $length = $body !== null ? strlen($body) : 0;
            // Combine the normal small response's HEADERS and DATA in one socket write.
            // Fall back to flow-controlled DATA writes when either peer window is exhausted.
            if (!$end && $length > 0 && $length <= min(Frame::MAX_FRAME_SIZE, $this->sendWindow, $stream->sendWindow)) {
                $this->sendWindow -= $length;
                $stream->sendWindow -= $length;
                $frames .= Frame::encode(Frame::DATA, Frame::END_STREAM, $stream->id, $body);
                $end = true;
            }
            $this->connection->write($frames, $this->config->writeTimeout);
            $stream->localEnded = $end;
        }, $stream->signal);
    }

    public function sendData(Stream $stream, string $data, bool $end): void
    {
        $stream->output()->synchronized(fn () => $this->writeData($stream, $data, $end), $stream->signal);
    }

    private function writeData(Stream $stream, string $data, bool $end): void
    {
        $stream->signal->throwIfAborted();
        if ($stream->localEnded) {
            throw new ServerError('HTTP/2 response stream already ended');
        }
        $length = strlen($data);
        $offset = 0;
        $deadline = $this->config->writeTimeout > 0 ? microtime(true) + $this->config->writeTimeout : 0.0;
        while ($offset < $length) {
            $stream->signal->throwIfAborted();
            $n = $this->writes->synchronized(function () use ($stream, $data, $length, $offset, $end): int {
                $stream->signal->throwIfAborted();
                $n = min($this->sendWindow, $stream->sendWindow, Frame::MAX_FRAME_SIZE, $length - $offset);
                if ($n <= 0) {
                    return 0;
                }
                $this->sendWindow -= $n;
                $stream->sendWindow -= $n;
                $part = substr($data, $offset, $n);
                $this->connection->write(Frame::encode(Frame::DATA, $end && $offset + $n === $length ? Frame::END_STREAM : 0, $stream->id, $part), $this->config->writeTimeout);
                return $n;
            }, $stream->signal);
            if ($n === 0) {
                $stream->waitForWindow($deadline);
                continue;
            }
            $offset += $n;
        }
        if ($length === 0 && $end) {
            $this->writes->synchronized(function () use ($stream): void {
                $stream->signal->throwIfAborted();
                $this->connection->write(Frame::encode(Frame::DATA, Frame::END_STREAM, $stream->id), $this->config->writeTimeout);
            }, $stream->signal);
        }
        $stream->localEnded = $end;
    }

    private function finish(Stream $stream): void
    {
        if (!$stream->remoteEnded) {
            $this->reset($stream->id, 0);
        } else {
            $this->remove($stream->id, 'Stream completed');
        }
    }

    public function reset(int $id, int $code): void
    {
        $this->remove($id, 'Stream reset');
        if (!$this->closing && $this->connection->isOpen()) {
            $this->send(Frame::encode(Frame::RST_STREAM, 0, $id, pack('N', $code)));
        }
    }

    private function remove(int $id, string $reason): void
    {
        $stream = $this->streams[$id] ?? null;
        if ($stream === null) {
            return;
        }
        unset($this->streams[$id]);
        $stream->cancel($reason);
        $this->credit(null, $stream->discard());
        $this->connection->idle = $this->streams === [];
    }

    private function send(string $frames): void
    {
        $this->writes->synchronized(fn () => $this->connection->write($frames, $this->config->writeTimeout), $this->connection->signal);
    }
}
