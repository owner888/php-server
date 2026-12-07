<?php

declare(strict_types=1);

namespace Owner888\Server\WebSocket;

use Owner888\Server\ServerError;

/**
 * WebSocket protocol or message error carrying an RFC 6455 close status code.
 */
final class WebSocketError extends ServerError
{
    public function __construct(
        string $message,
        public readonly int $closeCode = 1002,
    ) {
        parent::__construct($message, $closeCode);
    }
}
