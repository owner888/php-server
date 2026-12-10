<?php

declare(strict_types=1);

namespace Owner888\Server;

use InvalidArgumentException;

/** TLS certificate chain and optional separate private key for a server listener. */
final readonly class TlsConfig
{
    public function __construct(
        public string $certificate,
        public ?string $privateKey = null,
        #[\SensitiveParameter]
        public ?string $passphrase = null,
        public float $handshakeTimeout = 15.0,
    ) {
        if (!extension_loaded('openssl')) {
            throw new InvalidArgumentException('TLS requires the OpenSSL extension');
        }
        if (!is_file($certificate) || !is_readable($certificate)) {
            throw new InvalidArgumentException('TLS certificate must be a readable PEM file');
        }
        if ($privateKey !== null && (!is_file($privateKey) || !is_readable($privateKey))) {
            throw new InvalidArgumentException('TLS private key must be a readable PEM file');
        }
        if ($handshakeTimeout <= 0.0 || !is_finite($handshakeTimeout)) {
            throw new InvalidArgumentException('TLS handshake timeout must be positive and finite');
        }
    }
}
