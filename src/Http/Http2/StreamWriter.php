<?php

declare(strict_types=1);

namespace Owner888\Server\Http\Http2;

use Fiber;
use LogicException;
use Owner888\Async\AbortError;
use Owner888\Async\AbortSignal;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Owner888\Server\Connection;
use Owner888\Server\Http\ProtocolException;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\WebSocket\WebSocketConnection;
use RuntimeException;
use Stringable;

/** Same public response API, with HEADERS/DATA frames instead of HTTP/1.1 serialization. */
final class StreamWriter extends ResponseWriter
{
    private const string HEADER_NAME_CHARS = "!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyz";
    private const array FORBIDDEN_HEADERS = [
        'connection' => true,
        'keep-alive' => true,
        'proxy-connection' => true,
        'transfer-encoding' => true,
        'upgrade' => true,
        'te' => true,
    ];

    private ?int $declaredLength = null;
    private int $sentBytes = 0;

    public function __construct(Connection $connection, private readonly Stream $stream, bool $headRequest)
    {
        parent::__construct($connection, headRequest: $headRequest);
    }

    #[\Override]
    public function isOpen(): bool
    {
        return !$this->finished && !$this->stream->signal->aborted();
    }

    #[\Override]
    public function signal(): AbortSignal
    {
        return $this->stream->signal;
    }

    #[\Override]
    public function shouldKeepAlive(): bool
    {
        return !$this->signal()->aborted();
    }

    #[\Override]
    public function sendJsonRaw(string $encodedJson, int $status = 200, array $headers = []): void
    {
        if (!$this->finished && !$this->headersSent && !$this->headRequest && $this->status === 200
            && $status === 200 && $this->headers === [] && $headers === []) {
            $this->headersSent = true;
            $this->stream->session->sendJson($this->stream, $encodedJson);
            $this->finished = true;
            return;
        }
        if (!isset($this->headers['content-type'])) {
            $this->header('Content-Type', 'application/json; charset=utf-8');
        }
        $this->send($encodedJson, $status, $headers);
    }

    #[\Override]
    public function send(string $body = '', ?int $status = null, array $headers = []): void
    {
        if ($this->finished || $this->headersSent) {
            throw new LogicException('Response already started');
        }
        if ($status !== null) {
            $this->status($status);
        }
        $this->withHeaders($headers);
        if ($this->isBodyForbidden($this->status)) {
            $body = '';
            unset($this->headers['content-length']);
        } else {
            $this->header('Content-Length', (string) strlen($body));
        }
        $end = $this->headRequest || $body === '';
        $this->flush($end, $end ? null : $body);
        if (!$end && !$this->stream->localEnded) {
            $this->stream->session->sendData($this->stream, $body, true);
        }
        $this->sentBytes = strlen($body);
        $this->finished = true;
    }

    #[\Override]
    public function write(string $chunk): void
    {
        if ($this->finished) {
            throw new LogicException('Response already finished');
        }
        if (!$this->headersSent) {
            $this->flush($this->headRequest || $this->isBodyForbidden($this->status));
        }
        if (!$this->stream->localEnded && $chunk !== '') {
            $total = $this->sentBytes + strlen($chunk);
            if ($this->declaredLength !== null && $total > $this->declaredLength) {
                throw new LogicException('Response body exceeds Content-Length');
            }
            $this->stream->session->sendData($this->stream, $chunk, false);
            $this->sentBytes = $total;
        }
    }

    #[\Override]
    public function end(): void
    {
        if ($this->finished) {
            return;
        }
        if (!$this->headersSent) {
            $this->send('');
            return;
        }
        if (!$this->stream->localEnded) {
            if ($this->declaredLength !== null && $this->sentBytes !== $this->declaredLength) {
                throw new LogicException('Response body does not match Content-Length');
            }
            $this->stream->session->sendData($this->stream, '', true);
        }
        $this->finished = true;
    }

    #[\Override]
    public function stream(iterable $chunks, int $status = 200, array $headers = []): void
    {
        $this->status($status)->withHeaders($headers);
        if (!isset($this->headers['content-type'])) {
            $this->header('Content-Type', 'application/octet-stream');
        }
        if (!isset($this->headers['x-accel-buffering'])) {
            $this->header('X-Accel-Buffering', 'no');
        }
        $this->flush($this->headRequest || $this->isBodyForbidden($status));
        try {
            if (!$this->stream->localEnded) {
                foreach ($chunks as $item) {
                    $bytes = match (true) {
                        is_string($item) => $item,
                        $item instanceof Stringable => (string) $item,
                        $item === null => '',
                        default => throw new RuntimeException('Expected string or Stringable stream chunk'),
                    };
                    $this->write($bytes);
                }
            }
            $this->end();
        } finally {
            unset($chunks);
        }
    }

    #[\Override]
    public function beginSse(array $headers = [], int $status = 200): void
    {
        if ($this->finished || $this->headersSent) {
            throw new LogicException('Response already started');
        }
        $this->sseMode = true;
        $this->status($status)->withHeaders($headers)->header('Content-Type', 'text/event-stream');
        if (!isset($this->headers['cache-control'])) {
            $this->header('Cache-Control', 'no-cache');
        }
        if (!isset($this->headers['x-accel-buffering'])) {
            $this->header('X-Accel-Buffering', 'no');
        }
        $this->flush($this->headRequest || $this->isBodyForbidden($status));
    }

    #[\Override]
    public function sendSseEvent(mixed $event): bool
    {
        if (!$this->sseMode) {
            throw new LogicException('Call beginSse() first');
        }
        if (!$this->isOpen()) {
            return false;
        }
        try {
            $this->write(self::formatSseEvent($event));
            return true;
        } catch (AbortError) {
            return false;
        }
    }

    #[\Override]
    public function closeSse(): void
    {
        $this->end();
    }

    #[\Override]
    public function sse(iterable $events, array $headers = [], int $status = 200): void
    {
        $this->beginSse($headers, $status);
        try {
            if (!$this->stream->localEnded) {
                foreach ($events as $event) {
                    $this->sendSseEvent($event);
                }
            }
            $this->end();
        } finally {
            unset($events);
        }
    }

    #[\Override]
    public function file(string $filepath, array $headers = [], int $chunkSize = self::DEFAULT_FILE_CHUNK_SIZE): void
    {
        if ($chunkSize <= 0 || !is_file($filepath) || !is_readable($filepath)) {
            throw new RuntimeException('Invalid file or chunk size');
        }
        $size = filesize($filepath);
        if ($size === false) {
            throw new RuntimeException('Unable to stat file');
        }
        $this->withHeaders($headers);
        if (!isset($this->headers['content-type'])) {
            $this->header('Content-Type', self::detectMimeType($filepath));
        }
        $this->header('Content-Length', (string) $size);
        $this->flush($this->headRequest || $this->isBodyForbidden($this->status) || $size === 0);
        if (!$this->stream->localEnded) {
            $handle = fopen($filepath, 'rb');
            if ($handle === false) {
                throw new RuntimeException('Unable to open file');
            }
            try {
                $remaining = $size;
                $chunks = 0;
                while ($remaining > 0) {
                    $data = fread($handle, min($chunkSize, $remaining));
                    if ($data === false || $data === '') {
                        throw new RuntimeException('File truncated');
                    }
                    $this->write($data);
                    $remaining -= strlen($data);
                    if ((++$chunks % 4) === 0 && Fiber::getCurrent() !== null) {
                        $deferred = new Deferred();
                        Loop::scheduler()->defer(static fn () => $deferred->complete(null));
                        $deferred->future->await();
                    }
                }
            } finally {
                fclose($handle);
            }
        }
        $this->end();
    }

    #[\Override]
    public function upgrade(Request $request, ?string $subprotocol = null, array $extraHeaders = [], int $maxMessageBytes = WebSocketConnection::DEFAULT_MAX_MESSAGE_BYTES): WebSocketConnection
    {
        throw new ProtocolException(400, 'WebSocket upgrade requires an HTTP/1.1 listener');
    }

    private function flush(bool $end, ?string $body = null): void
    {
        if ($this->headersSent) {
            return;
        }
        if ($this->status < 200 || $this->status > 599) {
            throw new LogicException('Invalid final HTTP/2 response status');
        }
        if ($this->isBodyForbidden($this->status)) {
            unset($this->headers['content-length']);
        }
        if (isset($this->headers['content-length'])) {
            $values = $this->headers['content-length']['values'];
            if (count($values) !== 1 || !ctype_digit($values[0]) || strlen($values[0]) > 18) {
                throw new LogicException('Invalid response Content-Length');
            }
            $this->declaredLength = (int) $values[0];
        }
        $fields = [[':status', (string) $this->status]];
        foreach ($this->headers as $name => $entry) {
            if (isset(self::FORBIDDEN_HEADERS[$name]) || $name === '' || strspn($name, self::HEADER_NAME_CHARS) !== strlen($name)) {
                continue;
            }
            foreach ($entry['values'] as $value) {
                if (strpbrk($value, "\r\n\0") === false) {
                    $fields[] = [$name, $value];
                }
            }
        }
        $this->headersSent = true;
        $this->stream->session->sendHeaders($this->stream, $fields, $end, $body);
    }
}
