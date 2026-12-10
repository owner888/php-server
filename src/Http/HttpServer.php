<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Closure;
use Owner888\Async\AbortController;
use Owner888\Async\AbortError;
use Owner888\Async\Async;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Owner888\Server\Connection;
use Owner888\Server\Http\Http2\Frame as Http2Frame;
use Owner888\Server\Http\Http2\Session as Http2Session;
use Owner888\Server\ServerConfig;
use Owner888\Server\ServerError;
use Throwable;

/**
 * Fiber-native HTTP server powered by `owner888/php-async`.
 *
 * The default HTTP/1.1 listener handles sequential Keep-Alive requests in one Fiber.
 * With HTTP/2 enabled, cleartext prefaces or TLS ALPN select multiplexed request Fibers.
 */
final class HttpServer
{
    public readonly ServerConfig $config;

    /** @var Closure(Request, ResponseWriter): void */
    private readonly Closure $handler;

    /** @var ?Closure(Throwable, ?Request): void */
    private readonly ?Closure $onError;

    /** @var resource|null */
    private mixed $serverSocket = null;

    private string $boundAddress = '';

    private int $boundPort = 0;

    private bool $stopping = false;

    private ?AbortController $acceptAbort = null;

    private ?string $acceptWatcher = null;

    /** @var ?Deferred<null> */
    private ?Deferred $acceptDeferred = null;

    /** @var array<int, Connection> */
    private array $connections = [];

    /** @var ?Deferred<null> */
    private ?Deferred $drained = null;

    /**
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param resource|null $sharedSocket Pre-bound listening socket shared across forked workers (e.g. Darwin multi-worker)
     */
    public function __construct(
        Closure $handler,
        ?ServerConfig $config = null,
        ?Closure $onError = null,
        mixed $sharedSocket = null,
    ) {
        $this->handler = $handler;
        $this->config = $config ?? new ServerConfig();
        $this->onError = $onError;
        if (is_resource($sharedSocket)) {
            stream_set_blocking($sharedSocket, false);
            $this->serverSocket = $sharedSocket;
            $name = @stream_socket_get_name($sharedSocket, false);
            if (is_string($name)) {
                $this->boundAddress = $name;
                $lastColon = strrpos($name, ':');
                if ($lastColon !== false) {
                    $this->boundPort = (int) substr($name, $lastColon + 1);
                }
            }
        }
    }

    /**
     * Bind the listening TCP socket (safe to call before `serve()`, e.g. with `port: 0`).
     */
    public function listen(): void
    {
        if ($this->serverSocket !== null) {
            return;
        }

        $socketOpts = [
            'backlog' => $this->config->backlog,
            'so_reuseaddr' => true,
        ];
        if ($this->config->reusePort) {
            $socketOpts['so_reuseport'] = true;
        }

        $context = stream_context_create(['socket' => $socketOpts]);
        $errno = 0;
        $errstr = '';
        $warning = '';

        set_error_handler(static function (int $severity, string $message) use (&$warning): bool {
            $warning = $message;
            return true;
        });
        try {
            $socket = stream_socket_server(
                $this->config->bindUri(),
                $errno,
                $errstr,
                STREAM_SERVER_BIND | STREAM_SERVER_LISTEN,
                $context,
            );
        } finally {
            restore_error_handler();
        }

        if ($socket === false) {
            $detail = $errstr !== '' ? $errstr : $warning;
            throw new ServerError("Failed to listen on {$this->config->bindUri()}: {$detail}");
        }

        stream_set_blocking($socket, false);
        $this->serverSocket = $socket;

        $name = stream_socket_get_name($socket, false);
        if (is_string($name)) {
            $this->boundAddress = $name;
            $lastColon = strrpos($name, ':');
            if ($lastColon !== false) {
                $this->boundPort = (int) substr($name, $lastColon + 1);
            }
        }
    }

    public function address(): string
    {
        return $this->boundAddress;
    }

    public function port(): int
    {
        return $this->boundPort;
    }

    public function activeConnections(): int
    {
        return count($this->connections);
    }

    /**
     * Run the Fiber accept loop until `stop()` is called, then drain active connections.
     */
    public function serve(): void
    {
        if ($this->stopping) {
            return;
        }
        $this->listen();
        $this->acceptAbort = new AbortController();
        $scheduler = Loop::scheduler();
        if ($scheduler instanceof Loop && method_exists($scheduler, 'setStrictStreamValidation')) {
            $scheduler->setStrictStreamValidation(false);
        }

        try {
            while (!$this->stopping && $this->serverSocket !== null) {
                $client = $this->acceptNext();
                if ($client === null) {
                    continue;
                }

                [$stream, $peer] = $client;

                if (count($this->connections) >= $this->config->maxConnections) {
                    $this->rejectBusy($stream);
                    continue;
                }

                $conn = new Connection($stream, $peer);
                $connId = spl_object_id($conn);
                $this->connections[$connId] = $conn;

                Async::spawn(function () use ($conn, $connId): void {
                    try {
                        $this->handleConnection($conn);
                    } finally {
                        unset($this->connections[$connId]);
                        $conn->idle = false;
                        $conn->close('Connection finished');
                        if ($this->stopping && $this->connections === [] && $this->drained !== null && !$this->drained->isComplete()) {
                            $this->drained->complete(null);
                        }
                    }
                });
            }
        } finally {
            $this->closeListeningSocket();
            $this->drainConnections();
        }
    }

    /**
     * Initiate graceful shutdown: stop accepting new connections, close idle Keep-Alive
     * connections immediately, and allow in-flight requests up to `drainTimeout` to finish.
     */
    public function stop(): void
    {
        if ($this->stopping) {
            return;
        }
        $this->stopping = true;
        $this->acceptAbort?->abort('Server stopping');
        $this->closeListeningSocket();

        // Immediately close idle Keep-Alive connections; active in-flight ones finish naturally
        foreach ($this->connections as $conn) {
            if ($conn->idle) {
                $conn->close('Server shutting down');
            }
        }
    }

    /**
     * @return ?array{0: resource, 1: ?string}
     */
    private function acceptNext(): ?array
    {
        if ($this->serverSocket === null || $this->stopping) {
            return null;
        }

        $peer = null;
        $stream = @stream_socket_accept($this->serverSocket, 0.0, $peer);

        if ($stream !== false) {
            return [$stream, is_string($peer) ? $peer : null];
        }

        if ($this->stopping || $this->serverSocket === null) {
            return null;
        }

        // Suspend until a new connection arrives or stop() aborts the accept wait
        $loop = Loop::scheduler();
        $deferred = new Deferred();
        $this->acceptDeferred = $deferred;
        $abortListener = null;
        $acceptAbort = $this->acceptAbort;

        $settle = function () use ($loop, $deferred, &$abortListener, $acceptAbort): void {
            if ($deferred->isComplete()) {
                return;
            }
            if ($this->acceptWatcher !== null) {
                $loop->cancel($this->acceptWatcher);
                $this->acceptWatcher = null;
            }
            if ($abortListener !== null && $acceptAbort !== null) {
                $acceptAbort->signal->removeListener($abortListener);
                $abortListener = null;
            }
            if ($this->acceptDeferred === $deferred) {
                $this->acceptDeferred = null;
            }
            $deferred->complete(null);
        };

        $this->acceptWatcher = $loop->onReadable($this->serverSocket, $settle);
        if ($acceptAbort !== null) {
            $abortListener = $acceptAbort->signal->onAbort($settle);
        }

        $deferred->future->await();
        return null;
    }

    private function handleConnection(Connection $conn): void
    {
        try {
            if ($this->config->tls !== null) {
                $negotiated = $conn->negotiateTls($this->config->tls, $this->config->http2);
                $http2 = $this->config->http2 && $negotiated === 'h2';
            } else {
                $http2 = $this->config->http2 && $conn->hasPrefix(Http2Frame::PREFACE, $this->config->headerTimeout);
            }
        } catch (AbortError|ServerError) {
            // Protocol detection and TLS negotiation are connection-local operations.
            return;
        }
        if ($http2) {
            new Http2Session($conn, $this->config, $this->handler, $this->reportError(...))->run();
            return;
        }
        $firstRequest = true;
        $emptyBody = RequestBody::empty();
        $headerTimeout = $this->config->headerTimeout;
        $idleTimeout = $this->config->idleTimeout;
        $writeTimeout = $this->config->writeTimeout;
        $handler = $this->handler;

        while ($conn->isOpen() && !$this->stopping) {
            $timeout = $firstRequest ? $headerTimeout : $idleTimeout;

            if (!$firstRequest && !$conn->hasBufferedData()) {
                $conn->idle = true;
            }

            try {
                $request = HttpParser::parse($conn, $this->config, $timeout);
            } catch (ProtocolException $e) {
                $conn->idle = false;
                $this->sendErrorSafe($conn, $e->statusCode, $e->getMessage());
                return;
            } catch (AbortError|ServerError) {
                $conn->idle = false;
                return;
            }

            $conn->idle = false;
            $firstRequest = false;

            if ($request === null) {
                return;
            }

            $wantKeepAlive = !$this->stopping
                && (!isset($request->headers['connection']) ? $request->protocolVersion !== '1.0' : $request->keepAlive());
            $writer = new ResponseWriter(
                connection: $conn,
                writeTimeout: $writeTimeout,
                keepAlive: $wantKeepAlive,
                headRequest: $request->method === 'HEAD',
            );

            try {
                $handler($request, $writer);
                if (!$writer->isFinished() && $conn->isOpen()) {
                    $writer->end();
                }
            } catch (ProtocolException $e) {
                if (!$writer->headersSent() && $conn->isOpen()) {
                    $extra = $e->statusCode === 426 ? ['Sec-WebSocket-Version' => '13'] : [];
                    $this->sendErrorSafe($conn, $e->statusCode, $e->getMessage(), $extra);
                }
                return;
            } catch (AbortError) {
                return;
            } catch (Throwable $e) {
                $this->reportError($e, $request);
                if (!$writer->headersSent() && $conn->isOpen()) {
                    $this->sendErrorSafe($conn, 500, 'Internal Server Error');
                }
                return;
            }

            if (!$writer->shouldKeepAlive() || $this->stopping) {
                return;
            }

            // Ensure any unread request body does not desync the next Keep-Alive request
            if ($request->body !== $emptyBody && !$request->body->isConsumed()) {
                try {
                    if (!$request->body->drain()) {
                        return;
                    }
                } catch (Throwable) {
                    return;
                }
            }
        }
    }

    private function drainConnections(): void
    {
        if ($this->connections === []) {
            return;
        }

        // Close any idle connections immediately
        foreach ($this->connections as $conn) {
            if ($conn->idle) {
                $conn->close('Server shutting down');
            }
        }

        if ($this->connections === []) {
            return;
        }

        $drainTimeout = $this->config->drainTimeout;
        if ($drainTimeout > 0.0) {
            $this->drained = new Deferred();
            $loop = Loop::scheduler();
            $timer = $loop->delay($drainTimeout, function (): void {
                if ($this->drained !== null && !$this->drained->isComplete()) {
                    $this->drained->complete(null);
                }
            });
            try {
                $this->drained->future->await();
            } finally {
                $loop->cancel($timer);
                $this->drained = null;
            }
        }

        // Force-close any stubborn connections still open after drain timeout
        foreach ($this->connections as $conn) {
            $conn->close('Drain timeout exceeded');
        }
    }

    private function closeListeningSocket(): void
    {
        // Always cancel the accept watcher BEFORE fclose() so Io\Poll / stream_select never watches a closed fd
        if ($this->acceptWatcher !== null) {
            Loop::scheduler()->cancel($this->acceptWatcher);
            $this->acceptWatcher = null;
        }
        if ($this->acceptDeferred !== null && !$this->acceptDeferred->isComplete()) {
            $this->acceptDeferred->complete(null);
            $this->acceptDeferred = null;
        }

        if ($this->serverSocket !== null) {
            $socket = $this->serverSocket;
            $this->serverSocket = null;
            set_error_handler(static fn (): bool => true);
            try {
                fclose($socket);
            } finally {
                restore_error_handler();
            }
        }
    }

    /** @param resource $stream */
    private function rejectBusy(mixed $stream): void
    {
        set_error_handler(static fn (): bool => true);
        try {
            if (!$this->config->http2 && $this->config->tls === null) {
                fwrite($stream, "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 19\r\n\r\nService Unavailable");
            }
            fclose($stream);
        } finally {
            restore_error_handler();
        }
    }

    /**
     * @param array<string, string|list<string>> $headers
     */
    private function sendErrorSafe(Connection $conn, int $status, string $message, array $headers = []): void
    {
        if (!$conn->isOpen()) {
            return;
        }
        try {
            $writer = new ResponseWriter($conn, min(5.0, $this->config->writeTimeout), keepAlive: false);
            $writer->text($message, $status, $headers);
        } catch (Throwable) {
            // Peer already gone
        }
    }

    private function reportError(Throwable $e, ?Request $request): void
    {
        if ($this->onError !== null) {
            try {
                ($this->onError)($e, $request);
            } catch (Throwable) {
                // Never let error reporter crash the worker loop
            }
        }
    }
}
