<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use InvalidArgumentException;
use Owner888\Async\AbortSignal;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use Throwable;

/**
 * Immutable definition of one named service group managed by `WorkerSupervisor`.
 *
 * A service is either:
 * - An HTTP/WebSocket server (`handler` provided), bound independently per worker with `SO_REUSEPORT`; or
 * - A custom long-running worker (`runner` provided, e.g. queue consumer, scheduler, TCP/MQTT daemon).
 */
final readonly class ServiceDefinition
{
    public ?ServerConfig $server;

    /**
     * @param ?Closure(Request, ResponseWriter): void $handler HTTP / WebSocket request handler
     * @param ?Closure(int, AbortSignal): void $runner Custom long-running worker loop
     * @param ?Closure(int): void $onWorkerStart Called in each worker after fork before listen/run
     * @param ?Closure(Throwable, ?Request): void $onError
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
    ) {
        if ($name === '') {
            throw new InvalidArgumentException('Service name cannot be empty');
        }
        if ($count < 1) {
            throw new InvalidArgumentException("Service '{$name}' worker count must be >= 1, got {$count}");
        }
        if ($handler === null && $runner === null) {
            throw new InvalidArgumentException("Service '{$name}' requires either a handler or a runner");
        }
        if ($handler !== null && $runner !== null) {
            throw new InvalidArgumentException("Service '{$name}' cannot set both handler and runner");
        }

        if ($handler !== null) {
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

        return "{$this->protocol}://{$host}:{$this->server->port}";
    }
}
