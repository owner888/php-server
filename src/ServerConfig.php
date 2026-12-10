<?php

declare(strict_types=1);

namespace Owner888\Server;

use InvalidArgumentException;

/**
 * Immutable server configuration.
 */
final readonly class ServerConfig
{
    public function __construct(
        public string $host = '127.0.0.1',
        public int $port = 9527,
        public int $backlog = 1024,
        public bool $reusePort = false,
        public int $maxConnections = 4096,
        public int $maxHeaderBytes = 16384,
        public int $maxBodyBytes = 33554432,
        public float $headerTimeout = 15.0,
        public float $bodyTimeout = 60.0,
        public float $writeTimeout = 30.0,
        public float $idleTimeout = 60.0,
        public float $drainTimeout = 5.0,
        public bool $http2 = false,
        public int $maxConcurrentStreams = 100,
        public ?TlsConfig $tls = null,
        public int $streamFiberPoolSize = 0,
    ) {
        if ($port < 0 || $port > 65535) {
            throw new InvalidArgumentException("Invalid port: {$port}");
        }
        if ($backlog <= 0) {
            throw new InvalidArgumentException("Backlog must be positive, got {$backlog}");
        }
        if ($maxConnections <= 0) {
            throw new InvalidArgumentException("maxConnections must be positive, got {$maxConnections}");
        }
        if ($maxConcurrentStreams <= 0 || $maxConcurrentStreams > 65535) {
            throw new InvalidArgumentException('maxConcurrentStreams must be between 1 and 65535');
        }
        if ($streamFiberPoolSize < 0 || $streamFiberPoolSize > $maxConcurrentStreams) {
            throw new InvalidArgumentException('streamFiberPoolSize must be between 0 and maxConcurrentStreams');
        }
        if ($maxHeaderBytes <= 0) {
            throw new InvalidArgumentException("maxHeaderBytes must be positive, got {$maxHeaderBytes}");
        }
        if ($maxBodyBytes < 0) {
            throw new InvalidArgumentException("maxBodyBytes cannot be negative, got {$maxBodyBytes}");
        }
    }

    public function bindUri(): string
    {
        $host = str_contains($this->host, ':') && !str_starts_with($this->host, '[')
            ? "[{$this->host}]"
            : $this->host;

        return "tcp://{$host}:{$this->port}";
    }
}
