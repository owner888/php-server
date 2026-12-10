<?php

declare(strict_types=1);

namespace Owner888\Server\Http\Http2;

use Owner888\Server\Connection;

/** HTTP/2 wire-frame envelope (RFC 9113 §4). */
final readonly class Frame
{
    public const string PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    public const int DATA = 0;
    public const int HEADERS = 1;
    public const int PRIORITY = 2;
    public const int RST_STREAM = 3;
    public const int SETTINGS = 4;
    public const int PUSH_PROMISE = 5;
    public const int PING = 6;
    public const int GOAWAY = 7;
    public const int WINDOW_UPDATE = 8;
    public const int CONTINUATION = 9;
    public const int END_STREAM = 1;
    public const int ACK = 1;
    public const int END_HEADERS = 4;
    public const int PADDED = 8;
    public const int PRIORITY_FLAG = 32;
    public const int MAX_FRAME_SIZE = 16384;
    public const int INITIAL_WINDOW = 65535;
    public const int MAX_WINDOW = 2147483647;

    public function __construct(
        public int $type,
        public int $flags,
        public int $streamId,
        public string $payload,
    ) {
    }

    public static function read(Connection $connection, float $timeout): self
    {
        $head = $connection->readExact(9, $timeout, readAhead: true);
        $length = (ord($head[0]) << 16) | (ord($head[1]) << 8) | ord($head[2]);
        if ($length > self::MAX_FRAME_SIZE) {
            throw new Http2Error(Http2Error::FRAME_SIZE_ERROR, 'Frame exceeds advertised maximum');
        }
        $streamId = unpack('N', $head, 5)[1] & self::MAX_WINDOW;
        return new self(ord($head[3]), ord($head[4]), $streamId, $connection->readExact($length, $timeout, readAhead: true));
    }

    public static function encode(int $type, int $flags, int $streamId, string $payload = ''): string
    {
        $length = strlen($payload);
        return substr(pack('N', $length), 1) . chr($type) . chr($flags) . pack('N', $streamId) . $payload;
    }

    public function has(int $flag): bool
    {
        return ($this->flags & $flag) !== 0;
    }

    /** Remove optional padding, retaining the initial padding byte in flow-control accounting. */
    public function unpadded(): string
    {
        if (!$this->has(self::PADDED)) {
            return $this->payload;
        }
        $length = strlen($this->payload);
        if ($length === 0 || ord($this->payload[0]) >= $length) {
            throw new Http2Error(Http2Error::PROTOCOL_ERROR, 'Invalid frame padding');
        }
        return substr($this->payload, 1, $length - 1 - ord($this->payload[0]));
    }
}
