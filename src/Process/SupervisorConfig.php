<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use InvalidArgumentException;
use Owner888\Server\ServerConfig;

/**
 * Immutable configuration for the multi-process Master/Worker supervisor.
 */
final readonly class SupervisorConfig
{
    public ServerConfig $server;

    public function __construct(
        ServerConfig $server = new ServerConfig(),
        public int $workers = 2,
        public ?string $pidFile = null,
        public ?string $logFile = null,
        public bool $daemonize = false,
        public float $readyTimeout = 5.0,
        public float $stopTimeout = 10.0,
        public float $restartBackoff = 0.25,
    ) {
        if ($workers < 1) {
            throw new InvalidArgumentException("Worker count must be >= 1, got {$workers}");
        }
        if ($readyTimeout <= 0.0) {
            throw new InvalidArgumentException("readyTimeout must be > 0, got {$readyTimeout}");
        }
        if ($stopTimeout <= 0.0) {
            throw new InvalidArgumentException("stopTimeout must be > 0, got {$stopTimeout}");
        }
        if ($restartBackoff < 0.0) {
            throw new InvalidArgumentException("restartBackoff cannot be negative, got {$restartBackoff}");
        }

        // Always enable SO_REUSEPORT under WorkerSupervisor so both multi-worker
        // and single-worker zero-downtime rolling reloads can overlap old and new generations.
        $this->server = !$server->reusePort
            ? new ServerConfig(
                host: $server->host,
                port: $server->port,
                backlog: $server->backlog,
                reusePort: true,
                maxConnections: $server->maxConnections,
                maxHeaderBytes: $server->maxHeaderBytes,
                maxBodyBytes: $server->maxBodyBytes,
                headerTimeout: $server->headerTimeout,
                bodyTimeout: $server->bodyTimeout,
                writeTimeout: $server->writeTimeout,
                idleTimeout: $server->idleTimeout,
                drainTimeout: $server->drainTimeout,
                http2: $server->http2,
                maxConcurrentStreams: $server->maxConcurrentStreams,
                tls: $server->tls,
                streamFiberPoolSize: $server->streamFiberPoolSize,
            )
            : $server;
    }

    public function withDaemonize(bool $daemonize): self
    {
        return new self(
            server: $this->server,
            workers: $this->workers,
            pidFile: $this->pidFile,
            logFile: $this->logFile,
            daemonize: $daemonize,
            readyTimeout: $this->readyTimeout,
            stopTimeout: $this->stopTimeout,
            restartBackoff: $this->restartBackoff,
        );
    }
}
