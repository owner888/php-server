<?php

declare(strict_types=1);

namespace Owner888\Server;

use RuntimeException;

/**
 * Base runtime exception for transport and server lifecycle failures.
 */
class ServerError extends RuntimeException
{
}
