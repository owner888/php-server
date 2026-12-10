<?php

declare(strict_types=1);

namespace Owner888\Server\Http\Http2;

use RuntimeException;

/** RFC 9113 error code with an optional stream scope. */
final class Http2Error extends RuntimeException
{
    public const int PROTOCOL_ERROR = 1;
    public const int INTERNAL_ERROR = 2;
    public const int FLOW_CONTROL_ERROR = 3;
    public const int STREAM_CLOSED = 5;
    public const int FRAME_SIZE_ERROR = 6;
    public const int REFUSED_STREAM = 7;
    public const int CANCEL = 8;
    public const int COMPRESSION_ERROR = 9;
    public const int ENHANCE_YOUR_CALM = 11;

    public function __construct(int $code, string $message, public readonly int $streamId = 0)
    {
        parent::__construct($message, $code);
    }
}
