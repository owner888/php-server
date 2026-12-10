<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Fiber;
use LogicException;
use Owner888\Async\AbortSignal;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Owner888\Server\Connection;
use Owner888\Server\ServerError;
use Owner888\Server\WebSocket\Handshake;
use Owner888\Server\WebSocket\WebSocketConnection;
use RuntimeException;
use Stringable;
use Throwable;

/**
 * Fiber-native HTTP/1.1 response writer with built-in backpressure.
 *
 * Supports fixed-length responses (`send()`, `json()`, `text()`, `file()`),
 * automatic chunked streaming (`write()`, `stream()`), and Server-Sent Events (`sse()`).
 */
class ResponseWriter
{
    public const int DEFAULT_FILE_CHUNK_SIZE = 65536;

    /** @var array<int, string> */
    private const array PHRASES = [
        100 => 'Continue',
        101 => 'Switching Protocols',
        200 => 'OK',
        201 => 'Created',
        202 => 'Accepted',
        204 => 'No Content',
        206 => 'Partial Content',
        301 => 'Moved Permanently',
        302 => 'Found',
        304 => 'Not Modified',
        307 => 'Temporary Redirect',
        308 => 'Permanent Redirect',
        400 => 'Bad Request',
        401 => 'Unauthorized',
        403 => 'Forbidden',
        404 => 'Not Found',
        405 => 'Method Not Allowed',
        408 => 'Request Timeout',
        409 => 'Conflict',
        413 => 'Payload Too Large',
        422 => 'Unprocessable Content',
        426 => 'Upgrade Required',
        429 => 'Too Many Requests',
        431 => 'Request Header Fields Too Large',
        500 => 'Internal Server Error',
        502 => 'Bad Gateway',
        503 => 'Service Unavailable',
        504 => 'Gateway Timeout',
        505 => 'HTTP Version Not Supported',
    ];

    /** @var array<string, string> */
    private const array EXTENSION_MIME_TYPES = [
        'txt'   => 'text/plain; charset=utf-8',
        'log'   => 'text/plain; charset=utf-8',
        'md'    => 'text/markdown; charset=utf-8',
        'csv'   => 'text/csv; charset=utf-8',
        'html'  => 'text/html; charset=utf-8',
        'htm'   => 'text/html; charset=utf-8',
        'css'   => 'text/css; charset=utf-8',
        'js'    => 'application/javascript; charset=utf-8',
        'mjs'   => 'application/javascript; charset=utf-8',
        'json'  => 'application/json; charset=utf-8',
        'xml'   => 'application/xml; charset=utf-8',
        'jpg'   => 'image/jpeg',
        'jpeg'  => 'image/jpeg',
        'png'   => 'image/png',
        'gif'   => 'image/gif',
        'webp'  => 'image/webp',
        'avif'  => 'image/avif',
        'svg'   => 'image/svg+xml',
        'ico'   => 'image/x-icon',
        'mp3'   => 'audio/mpeg',
        'wav'   => 'audio/wav',
        'ogg'   => 'audio/ogg',
        'm4a'   => 'audio/mp4',
        'mp4'   => 'video/mp4',
        'webm'  => 'video/webm',
        'pdf'   => 'application/pdf',
        'epub'  => 'application/epub+zip',
        'zip'   => 'application/zip',
        'gz'    => 'application/gzip',
        'wasm'  => 'application/wasm',
        'woff'  => 'font/woff',
        'woff2' => 'font/woff2',
        'ttf'   => 'font/ttf',
    ];

    protected int $status = 200;

    /** @var array<string, array{name: string, values: list<string>}> lowercase key => original name + values */
    protected array $headers = [];

    protected bool $headersSent = false;

    private bool $chunked = false;

    protected bool $sseMode = false;

    protected bool $finished = false;

    private bool $keepAlive;

    public function __construct(
        private readonly Connection $connection,
        private readonly float $writeTimeout = 30.0,
        bool $keepAlive = true,
        protected readonly bool $headRequest = false,
    ) {
        $this->keepAlive = $keepAlive;
    }

    public function status(int $code): self
    {
        if ($this->headersSent) {
            throw new LogicException('Cannot change status after response headers have been sent');
        }
        $this->status = $code;
        return $this;
    }

    /**
     * Set or replace a response header (case-insensitive).
     *
     * @param string|list<string> $value
     */
    public function header(string $name, string|array $value): self
    {
        if ($this->headersSent) {
            throw new LogicException('Cannot modify headers after response headers have been sent');
        }
        $values = is_array($value) ? array_values($value) : [$value];
        $this->headers[strtolower($name)] = ['name' => $name, 'values' => $values];
        return $this;
    }

    /**
     * Append a header value without overwriting existing values (e.g. Set-Cookie).
     */
    public function addHeader(string $name, string $value): self
    {
        if ($this->headersSent) {
            throw new LogicException('Cannot modify headers after response headers have been sent');
        }
        $key = strtolower($name);
        if (!isset($this->headers[$key])) {
            $this->headers[$key] = ['name' => $name, 'values' => [$value]];
        } else {
            $this->headers[$key]['values'][] = $value;
        }
        return $this;
    }

    /**
     * @param array<string, string|list<string>> $headers
     */
    public function withHeaders(array $headers): self
    {
        foreach ($headers as $name => $value) {
            $this->header((string) $name, $value);
        }
        return $this;
    }

    public function headersSent(): bool
    {
        return $this->headersSent;
    }

    public function isFinished(): bool
    {
        return $this->finished;
    }

    public function isOpen(): bool
    {
        return !$this->finished && $this->connection->isOpen();
    }

    public function signal(): AbortSignal
    {
        return $this->connection->signal;
    }

    public function shouldKeepAlive(): bool
    {
        return $this->keepAlive && !$this->sseMode && $this->connection->isOpen();
    }

    private const string JSON_200_KA_PREFIX = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nConnection: keep-alive\r\nContent-Length: ";

    private const string JSON_200_CLOSE_PREFIX = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nConnection: close\r\nContent-Length: ";

    /**
     * Ultra-fast path for sending a pre-encoded JSON body (avoids header array allocation & validation).
     *
     * @param array<string, string|list<string>> $headers
     */
    public function sendJsonRaw(string $encodedJson, int $status = 200, array $headers = []): void
    {
        if (
            !$this->finished
            && !$this->headersSent
            && $this->headers === []
            && !$this->headRequest
            && $status === 200
            && $this->status === 200
            && $headers === []
        ) {
            $prefix = $this->keepAlive ? self::JSON_200_KA_PREFIX : self::JSON_200_CLOSE_PREFIX;
            $this->headersSent = true;
            $this->connection->write($prefix . strlen($encodedJson) . "\r\n\r\n" . $encodedJson, $this->writeTimeout);
            $this->finished = true;
            return;
        }

        if (!isset($this->headers['content-type']) && !self::hasHeaderKey($headers, 'content-type')) {
            $headers = ['Content-Type' => 'application/json; charset=utf-8'] + $headers;
        }
        $this->send($encodedJson, $status, $headers);
    }

    /**
     * Send a complete fixed-length response and finish.
     *
     * @param array<string, string|list<string>> $headers
     */
    public function send(string $body = '', ?int $status = null, array $headers = []): void
    {
        if ($this->finished) {
            throw new LogicException('Response has already finished');
        }

        // Fast path for the 99% single-header 200 OK API response (zero header map allocation)
        if (
            !$this->headersSent
            && $this->headers === []
            && !$this->headRequest
            && ($status === null || $status === 200)
            && $this->status === 200
            && count($headers) === 1
            && isset($headers['Content-Type'])
            && is_string($headers['Content-Type'])
            && strpbrk($headers['Content-Type'], "\r\n") === false
        ) {
            $len = strlen($body);
            $conn = $this->keepAlive ? 'keep-alive' : 'close';
            $out = "HTTP/1.1 200 OK\r\nContent-Type: {$headers['Content-Type']}\r\nConnection: {$conn}\r\nContent-Length: {$len}\r\n\r\n{$body}";
            $this->headersSent = true;
            $this->connection->write($out, $this->writeTimeout);
            $this->finished = true;
            return;
        }

        if ($status !== null) {
            $this->status($status);
        }
        if ($headers !== []) {
            $this->withHeaders($headers);
        }

        $bodyForbidden = $this->isBodyForbidden($this->status);
        $payload = $bodyForbidden ? '' : $body;

        if (!$this->headersSent) {
            unset($this->headers['transfer-encoding']);
            if (!$bodyForbidden) {
                $this->headers['content-length'] = ['name' => 'Content-Length', 'values' => [(string) strlen($payload)]];
            } else {
                unset($this->headers['content-length']);
            }
            $head = $this->formatHead();
            $this->headersSent = true;
            $out = ($this->headRequest || $payload === '') ? $head : $head . $payload;
            $this->connection->write($out, $this->writeTimeout);
        }

        $this->finished = true;
    }

    /**
     * @param array<string, string|list<string>> $headers
     */
    public function text(string $text, int $status = 200, array $headers = []): void
    {
        if (!isset($this->headers['content-type']) && !self::hasHeaderKey($headers, 'content-type')) {
            $this->header('Content-Type', 'text/plain; charset=utf-8');
        }
        $this->send($text, $status, $headers);
    }

    /**
     * @param array<string, string|list<string>> $headers
     */
    public function json(mixed $data, int $status = 200, array $headers = []): void
    {
        if (!isset($this->headers['content-type']) && !self::hasHeaderKey($headers, 'content-type')) {
            $this->header('Content-Type', 'application/json; charset=utf-8');
        }
        $encoded = json_encode($data, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR);
        $this->send($encoded, $status, $headers);
    }

    /**
     * Write a streaming chunk (automatically uses `Transfer-Encoding: chunked`).
     * Suspends the current Fiber directly when the OS socket buffer is full.
     */
    public function write(string $chunk): void
    {
        if ($this->finished) {
            throw new LogicException('Cannot write to a finished response');
        }
        if ($this->isBodyForbidden($this->status)) {
            if (!$this->headersSent) {
                $this->flushHeaders(chunked: false);
            }
            return;
        }

        if (!$this->headersSent) {
            $this->flushHeaders(chunked: !$this->sseMode);
        }

        if ($chunk === '' || $this->headRequest) {
            return;
        }

        if ($this->chunked) {
            $frame = dechex(strlen($chunk)) . "\r\n{$chunk}\r\n";
            $this->connection->write($frame, $this->writeTimeout);
            return;
        }

        $this->connection->write($chunk, $this->writeTimeout);
    }

    /**
     * Stream an `iterable` / `Generator` of string chunks with native backpressure.
     *
     * Guarantees the Generator's `finally` block executes promptly on disconnect or error,
     * and closes the connection without sending `0\r\n\r\n` if an error aborts mid-stream.
     *
     * @param iterable<mixed> $chunks
     * @param array<string, string|list<string>> $headers
     */
    public function stream(iterable $chunks, int $status = 200, array $headers = []): void
    {
        if ($this->finished) {
            throw new LogicException('Response has already finished');
        }
        $this->status($status);
        $this->withHeaders($headers);
        if (!isset($this->headers['content-type'])) {
            $this->header('Content-Type', 'application/octet-stream');
        }
        if (!isset($this->headers['x-accel-buffering'])) {
            $this->header('X-Accel-Buffering', 'no');
        }

        $this->flushHeaders(chunked: !$this->isBodyForbidden($this->status));

        $completed = false;
        try {
            foreach ($chunks as $item) {
                if (!$this->connection->isOpen() || $this->connection->signal->aborted()) {
                    break;
                }
                $bytes = match (true) {
                    is_string($item) => $item,
                    $item instanceof Stringable => (string) $item,
                    $item === null => '',
                    default => throw new RuntimeException(
                        'ResponseWriter::stream() expects string|Stringable chunks, got ' . get_debug_type($item),
                    ),
                };
                if ($bytes !== '') {
                    $this->write($bytes);
                }
            }
            $completed = $this->connection->isOpen() && !$this->connection->signal->aborted();
        } finally {
            unset($chunks);
            if ($completed) {
                $this->end();
            } else {
                // Mid-stream abort/exception: close without sending chunked terminator
                $this->keepAlive = false;
                $this->finished = true;
                $this->connection->close('Stream aborted');
            }
        }
    }

    /**
     * Begin an imperative push-style Server-Sent Events (`text/event-stream`) response.
     *
     * Use together with `sendSseEvent()` and `closeSse()` when events are pushed by
     * asynchronous upstream callbacks or background Fibers.
     *
     * @param array<string, string|list<string>> $headers
     */
    public function beginSse(array $headers = [], int $status = 200): void
    {
        if ($this->finished || $this->headersSent) {
            throw new LogicException('Cannot begin SSE after response headers have been sent or finished');
        }
        $this->sseMode = true;
        $this->keepAlive = false;
        $this->status($status);
        $this->withHeaders($headers);
        $this->header('Content-Type', 'text/event-stream');
        if (!isset($this->headers['cache-control'])) {
            $this->header('Cache-Control', 'no-cache');
        }
        if (!isset($this->headers['x-accel-buffering'])) {
            $this->header('X-Accel-Buffering', 'no');
        }
        $this->header('Connection', 'close');

        $this->flushHeaders(chunked: false);
    }

    /**
     * Push one formatted SSE event on an active `beginSse()` stream.
     *
     * @param mixed $event `array{event?: string, data?: string, id?: string|int, retry?: int, comment?: string}` or string
     * @return bool `false` if the peer has disconnected or the stream is closed
     */
    public function sendSseEvent(mixed $event): bool
    {
        if (!$this->sseMode) {
            throw new LogicException('Call beginSse() before sendSseEvent()');
        }
        if ($this->finished || !$this->connection->isOpen() || $this->connection->signal->aborted()) {
            return false;
        }
        $frame = self::formatSseEvent($event);
        if ($frame === '') {
            return true;
        }
        try {
            $this->connection->write($frame, $this->writeTimeout);
            return true;
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Finish an active SSE stream by closing the connection cleanly (EOF).
     */
    public function closeSse(): void
    {
        if ($this->finished) {
            return;
        }
        $this->finished = true;
        $this->keepAlive = false;
        $this->connection->close('SSE completed');
    }

    /**
     * Stream Server-Sent Events (`text/event-stream`).
     *
     * Each yielded item can be:
     * - `array{event?: string, data?: string, id?: string|int, retry?: int, comment?: string}`
     * - `string` (sent as `data: ...`)
     *
     * @param iterable<mixed> $events
     * @param array<string, string|list<string>> $headers
     */
    public function sse(iterable $events, array $headers = [], int $status = 200): void
    {
        $this->beginSse($headers, $status);

        try {
            foreach ($events as $event) {
                if (!$this->sendSseEvent($event)) {
                    break;
                }
            }
        } finally {
            unset($events);
            $this->closeSse();
        }
    }

    /**
     * Stream a local file with fixed `Content-Length`, constant memory, and native backpressure.
     *
     * @param array<string, string|list<string>> $headers
     */
    public function file(string $filepath, array $headers = [], int $chunkSize = self::DEFAULT_FILE_CHUNK_SIZE): void
    {
        if ($this->finished) {
            throw new LogicException('Response has already finished');
        }
        if ($chunkSize <= 0) {
            throw new RuntimeException('File chunk size must be greater than 0');
        }
        if (!is_file($filepath) || !is_readable($filepath)) {
            throw new RuntimeException("File not found or not readable: {$filepath}");
        }

        $size = filesize($filepath);
        if ($size === false) {
            throw new RuntimeException("Unable to stat file: {$filepath}");
        }

        $this->withHeaders($headers);
        if (!isset($this->headers['content-type'])) {
            $this->header('Content-Type', self::detectMimeType($filepath));
        }
        unset($this->headers['transfer-encoding']);
        $this->headers['content-length'] = ['name' => 'Content-Length', 'values' => [(string) $size]];

        $handle = fopen($filepath, 'rb');
        if ($handle === false) {
            throw new RuntimeException("Failed to open file: {$filepath}");
        }

        $completed = false;
        try {
            $this->connection->write($this->formatHead(), $this->writeTimeout);
            $this->headersSent = true;

            if (!$this->headRequest && $size > 0) {
                $remaining = $size;
                $chunksSent = 0;
                while ($remaining > 0 && $this->connection->isOpen() && !$this->connection->signal->aborted()) {
                    $chunk = fread($handle, min($chunkSize, $remaining));
                    if ($chunk === false) {
                        throw new ServerError("Failed to read file: {$filepath}");
                    }
                    if ($chunk === '') {
                        break;
                    }
                    $remaining -= strlen($chunk);
                    $this->connection->write($chunk, $this->writeTimeout);
                    // Yield cooperatively between disk chunks when running inside a Fiber so fast
                    // large-file transfers (where kernel send buffers stay writable) never starve
                    // sibling connections or timers on the event loop.
                    if ($remaining > 0 && (++$chunksSent % 4) === 0 && Fiber::getCurrent() !== null) {
                        $deferred = new Deferred();
                        Loop::scheduler()->defer(static fn () => $deferred->complete(null));
                        $deferred->future->await();
                    }
                }
                $completed = $remaining === 0;
            } else {
                $completed = true;
            }
        } finally {
            fclose($handle);
            $this->finished = true;
            if (!$completed) {
                $this->keepAlive = false;
                $this->connection->close('File stream truncated');
            }
        }
    }

    /**
     * Upgrade this HTTP/1.1 connection to RFC 6455 WebSocket and hand ownership to `WebSocketConnection`.
     *
     * @param array<string, string|list<string>> $extraHeaders
     * @throws ProtocolException with 400 or 426 when the client handshake is invalid
     */
    public function upgrade(
        Request $request,
        ?string $subprotocol = null,
        array $extraHeaders = [],
        int $maxMessageBytes = WebSocketConnection::DEFAULT_MAX_MESSAGE_BYTES,
    ): WebSocketConnection {
        if ($this->headersSent || $this->finished) {
            throw new LogicException('Cannot upgrade connection after response headers have been sent');
        }

        $clientKey = Handshake::validate($request);
        $raw101 = Handshake::buildResponse($clientKey, $subprotocol, $extraHeaders);
        $this->connection->write($raw101, $this->writeTimeout);

        $this->headersSent = true;
        $this->finished = true;
        $this->keepAlive = false;

        return new WebSocketConnection(
            connection: $this->connection,
            writeTimeout: $this->writeTimeout,
            maxMessageBytes: $maxMessageBytes,
            subprotocol: $subprotocol,
        );
    }

    /**
     * Finish the response (sends `0\r\n\r\n` if chunked, or empty response if nothing sent yet).
     */
    public function end(): void
    {
        if ($this->finished) {
            return;
        }

        if (!$this->headersSent) {
            $this->send('');
            return;
        }

        if ($this->sseMode) {
            $this->closeSse();
            return;
        }

        if ($this->chunked && !$this->headRequest && $this->connection->isOpen()) {
            $this->connection->write("0\r\n\r\n", $this->writeTimeout);
        }

        $this->finished = true;
    }

    private function flushHeaders(bool $chunked): void
    {
        if ($this->headersSent) {
            return;
        }
        $this->chunked = $chunked;
        if ($chunked) {
            unset($this->headers['content-length']);
            $this->headers['transfer-encoding'] = ['name' => 'Transfer-Encoding', 'values' => ['chunked']];
        } else {
            unset($this->headers['transfer-encoding']);
        }
        $this->connection->write($this->formatHead(), $this->writeTimeout);
        $this->headersSent = true;
    }

    private function formatHead(): string
    {
        if (isset($this->headers['connection'])) {
            $connVal = strtolower(implode(',', $this->headers['connection']['values']));
            if (str_contains($connVal, 'close')) {
                $this->keepAlive = false;
            }
        } else {
            $this->headers['connection'] = [
                'name' => 'Connection',
                'values' => [$this->keepAlive ? 'keep-alive' : 'close'],
            ];
        }

        $phrase = self::PHRASES[$this->status] ?? '';
        $head = "HTTP/1.1 {$this->status}" . ($phrase !== '' ? " {$phrase}" : '') . "\r\n";

        foreach ($this->headers as $entry) {
            $name = $entry['name'];
            if (strpbrk($name, ":\r\n") !== false) {
                continue;
            }
            foreach ($entry['values'] as $val) {
                if (strpbrk($val, "\r\n") !== false) {
                    continue;
                }
                $head .= "{$name}: {$val}\r\n";
            }
        }

        return $head . "\r\n";
    }

    protected function isBodyForbidden(int $status): bool
    {
        return ($status >= 100 && $status < 200) || $status === 204 || $status === 304;
    }

    /** @param array<string, mixed> $headers */
    private static function hasHeaderKey(array $headers, string $lowerKey): bool
    {
        foreach ($headers as $k => $_) {
            if (strtolower((string) $k) === $lowerKey) {
                return true;
            }
        }
        return false;
    }

    protected static function formatSseEvent(mixed $event): string
    {
        if (is_string($event) || $event instanceof Stringable) {
            $data = (string) $event;
            if ($data === '') {
                return '';
            }
            return 'data: ' . str_replace("\n", "\ndata: ", $data) . "\n\n";
        }

        if (!is_array($event) || $event === []) {
            return '';
        }

        $buf = '';
        if (isset($event['comment'])) {
            $buf .= ': ' . str_replace("\n", "\n: ", (string) $event['comment']) . "\n";
        }
        if (isset($event['event'])) {
            $buf .= "event: {$event['event']}\n";
        }
        if (isset($event['id'])) {
            $buf .= "id: {$event['id']}\n";
        }
        if (isset($event['retry'])) {
            $buf .= "retry: {$event['retry']}\n";
        }
        if (array_key_exists('data', $event)) {
            $data = (string) $event['data'];
            $buf .= 'data: ' . str_replace("\n", "\ndata: ", $data) . "\n";
        }

        return $buf === '' ? '' : $buf . "\n";
    }

    protected static function detectMimeType(string $filepath): string
    {
        $ext = strtolower(pathinfo($filepath, PATHINFO_EXTENSION));
        if ($ext !== '' && isset(self::EXTENSION_MIME_TYPES[$ext])) {
            return self::EXTENSION_MIME_TYPES[$ext];
        }
        if (function_exists('mime_content_type')) {
            $detected = mime_content_type($filepath);
            if (is_string($detected) && $detected !== '') {
                return $detected;
            }
        }
        return 'application/octet-stream';
    }
}
