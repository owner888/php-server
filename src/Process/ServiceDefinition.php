<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use InvalidArgumentException;
use Owner888\Async\AbortSignal;
use Owner888\Server\Connection;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use Throwable;

/**
 * Immutable definition of one named service group managed by `WorkerSupervisor`.
 *
 * A service is one of:
 * - An HTTP/WebSocket server (`handler` provided), bound independently per worker with `SO_REUSEPORT`;
 * - A generic TCP protocol server (`tcpHandler` provided, e.g. MQTT broker, custom RPC), bound with `SO_REUSEPORT`; or
 * - A custom long-running worker (`runner` provided, e.g. queue consumer, scheduler).
 */
final readonly class ServiceDefinition
{
    public ?ServerConfig $server;

    /**
     * @param ?Closure(Request, ResponseWriter): void $handler HTTP / WebSocket request handler
     * @param ?Closure(int, AbortSignal): void $runner Custom long-running worker loop
     * @param ?Closure(int): void $onWorkerStart Called in each worker after fork before listen/run
     * @param ?Closure(Throwable, mixed): void $onError
     * @param ?Closure(Connection, AbortSignal): void $tcpHandler Generic TCP connection handler
     */
    public function __construct(
        public string $name,
        public int $count = 1,
        ?ServerConfig $server = null,
        public string $protocol = 'http',
        public ?Closure $handler = null,
        public ?Closure $runner = null,
        public ?Closure $onWorkerStart = null,
        public ?Closure $onError = null,
        public ?Closure $tcpHandler = null,
    ) {
        if ($name === '') {
            throw new InvalidArgumentException('Service name cannot be empty');
        }
        if ($count < 1) {
            throw new InvalidArgumentException("Service '{$name}' worker count must be >= 1, got {$count}");
        }
        $modes = ($handler !== null ? 1 : 0) + ($tcpHandler !== null ? 1 : 0) + ($runner !== null ? 1 : 0);
        if ($modes === 0) {
            throw new InvalidArgumentException("Service '{$name}' requires either a handler, tcpHandler, or runner");
        }
        if ($modes > 1) {
            throw new InvalidArgumentException("Service '{$name}' cannot set more than one of handler, tcpHandler, or runner");
        }

        if ($handler !== null || $tcpHandler !== null) {
            $base = $server ?? new ServerConfig();
            // Always enable SO_REUSEPORT so both multi-worker scaling and zero-downtime reloads work cleanly
            $this->server = !$base->reusePort
                ? new ServerConfig(
                    host: $base->host,
                    port: $base->port,
                    backlog: $base->backlog,
                    reusePort: true,
                    maxConnections: $base->maxConnections,
                    maxHeaderBytes: $base->maxHeaderBytes,
                    maxBodyBytes: $base->maxBodyBytes,
                    headerTimeout: $base->headerTimeout,
                    bodyTimeout: $base->bodyTimeout,
                    writeTimeout: $base->writeTimeout,
                    idleTimeout: $base->idleTimeout,
                    drainTimeout: $base->drainTimeout,
                    http2: $base->http2,
                    maxConcurrentStreams: $base->maxConcurrentStreams,
                    tls: $base->tls,
                    streamFiberPoolSize: $base->streamFiberPoolSize,
                )
                : $base;
        } else {
            $this->server = $server;
        }
    }

    /**
     * Create an HTTP / WebSocket service definition.
     *
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(int): void $onWorkerStart
     * @param ?Closure(Throwable, ?Request): void $onError
     */
    public static function http(
        string $name,
        ServerConfig $server,
        Closure $handler,
        int $count = 1,
        string $protocol = 'http',
        ?Closure $onWorkerStart = null,
        ?Closure $onError = null,
    ): self {
        return new self(
            name: $name,
            count: $count,
            server: $server,
            protocol: $protocol,
            handler: $handler,
            onWorkerStart: $onWorkerStart,
            onError: $onError,
        );
    }

    /**
     * Create a generic TCP protocol service definition (e.g. MQTT broker, Redis-like RPC, raw stream proxy).
     *
     * @param Closure(Connection, AbortSignal): void $handler
     * @param ?Closure(int): void $onWorkerStart
     * @param ?Closure(Throwable, Connection): void $onError
     */
    public static function tcp(
        string $name,
        ServerConfig $server,
        Closure $handler,
        int $count = 1,
        string $protocol = 'tcp',
        ?Closure $onWorkerStart = null,
        ?Closure $onError = null,
    ): self {
        return new self(
            name: $name,
            count: $count,
            server: $server,
            protocol: $protocol,
            onWorkerStart: $onWorkerStart,
            onError: $onError,
            tcpHandler: $handler,
        );
    }

    /**
     * Create a custom background/protocol worker service definition (queue consumer, broker, etc.).
     *
     * @param Closure(int, AbortSignal): void $runner
     * @param ?Closure(int): void $onWorkerStart
     */
    public static function worker(
        string $name,
        Closure $runner,
        int $count = 1,
        string $protocol = 'worker',
        ?Closure $onWorkerStart = null,
    ): self {
        return new self(
            name: $name,
            count: $count,
            server: null,
            protocol: $protocol,
            runner: $runner,
            onWorkerStart: $onWorkerStart,
        );
    }

    public function listenDisplay(): string
    {
        if ($this->server === null) {
            return 'none';
        }
        $host = str_contains($this->server->host, ':') && !str_starts_with($this->server->host, '[')
            ? "[{$this->server->host}]"
            : $this->server->host;

        $scheme = $this->server->tls === null ? $this->protocol : match ($this->protocol) {
            'http' => 'https',
            'ws' => 'wss',
            default => $this->protocol,
        };
        return "{$scheme}://{$host}:{$this->server->port}";
    }
}
