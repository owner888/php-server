<?php

declare(strict_types=1);

namespace Owner888\Server;

use Closure;
use Owner888\Async\AbortController;
use Owner888\Async\AbortError;
use Owner888\Async\AbortSignal;
use Owner888\Async\Async;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Throwable;

/**
 * Fiber-native generic asynchronous TCP server powered by `owner888/php-async`.
 *
 * Designed for custom binary/line protocols (e.g. MQTT brokers, RPC, internal proxies).
 * Each accepted TCP connection runs inside its own Fiber with native backpressure,
 * connection limits (`maxConnections`), and graceful shutdown draining (`drainTimeout`).
 */
final class TcpServer
{
    public readonly ServerConfig $config;

    /** @var Closure(Connection, AbortSignal): void */
    private readonly Closure $handler;

    /** @var ?Closure(Throwable, Connection): void */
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
     * @param Closure(Connection, AbortSignal): void $handler Called in its own Fiber per accepted connection
     * @param ?Closure(Throwable, Connection): void $onError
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
        if ($this->config->tls !== null || $this->config->http2) {
            throw new ServerError('TLS and HTTP/2 listener options require HttpServer');
        }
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
        $stopSignal = $this->acceptAbort->signal;

        try {
            while (!$this->stopping && $this->serverSocket !== null) {
                $client = $this->acceptNext();
                if ($client === null) {
                    continue;
                }

                [$stream, $peer] = $client;

                if (count($this->connections) >= $this->config->maxConnections) {
                    $this->closeRawStream($stream);
                    continue;
                }

                $conn = new Connection($stream, $peer);
                $connId = spl_object_id($conn);
                $this->connections[$connId] = $conn;

                Async::spawn(function () use ($conn, $connId, $stopSignal): void {
                    try {
                        ($this->handler)($conn, $stopSignal);
                    } catch (AbortError) {
                        // Clean abort during shutdown or peer close
                    } catch (Throwable $e) {
                        $this->reportError($e, $conn);
                    } finally {
                        unset($this->connections[$connId]);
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
     * Initiate graceful shutdown: stop accepting new connections, trigger `$stopSignal`,
     * and allow active connections up to `drainTimeout` to finish before force-closing.
     */
    public function stop(): void
    {
        if ($this->stopping) {
            return;
        }
        $this->stopping = true;
        $this->acceptAbort?->abort('Server stopping');
        $this->closeListeningSocket();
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
        set_error_handler(static fn (): bool => true);
        try {
            $stream = stream_socket_accept($this->serverSocket, 0.0, $peer);
        } finally {
            restore_error_handler();
        }

        if ($stream !== false) {
            return [$stream, is_string($peer) ? $peer : null];
        }

        if ($this->stopping || $this->serverSocket === null) {
            return null;
        }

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

    private function drainConnections(): void
    {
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

        foreach ($this->connections as $conn) {
            $conn->close('Drain timeout exceeded');
        }
    }

    private function closeListeningSocket(): void
    {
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
            $this->closeRawStream($socket);
        }
    }

    /** @param resource $stream */
    private function closeRawStream(mixed $stream): void
    {
        set_error_handler(static fn (): bool => true);
        try {
            fclose($stream);
        } finally {
            restore_error_handler();
        }
    }

    private function reportError(Throwable $e, Connection $conn): void
    {
        if ($this->onError !== null) {
            try {
                ($this->onError)($e, $conn);
            } catch (Throwable) {
                // Never let error reporter crash the worker loop
            }
        }
    }
}
