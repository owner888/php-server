<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Owner888\Server\ServerError;

/**
 * HTTP/1.1 protocol violation mapped directly to a status code (400 / 413 / 431 / 505).
 */
final class ProtocolException extends ServerError
{
    public function __construct(
        public readonly int $statusCode,
        string $message,
    ) {
        parent::__construct($message, $statusCode);
    }
}
