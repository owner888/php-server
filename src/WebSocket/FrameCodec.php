<?php

declare(strict_types=1);

namespace Owner888\Server\WebSocket;

use Owner888\Server\Connection;

/**
 * Strict RFC 6455 binary frame encoder and Fiber-native reader.
 */
final class FrameCodec
{
    /**
     * Encode a frame into wire bytes.
     *
     * Server-to-client frames MUST NOT be masked (`$mask = false`); `$mask = true` is provided
     * for client/test helpers.
     */
    public static function encode(Frame $frame, bool $mask = false): string
    {
        $payload = $frame->payload;
        $length = strlen($payload);

        if ($frame->opcode->isControl()) {
            if (!$frame->fin) {
                throw new WebSocketError('Control frames must not be fragmented', 1002);
            }
            if ($length > 125) {
                throw new WebSocketError('Control frame payload must not exceed 125 bytes', 1002);
            }
        }

        $firstByte = ($frame->fin ? 0x80 : 0x00) | $frame->opcode->value;
        $maskBit = $mask ? 0x80 : 0x00;

        if ($length <= 125) {
            $header = chr($firstByte) . chr($maskBit | $length);
        } elseif ($length <= 65535) {
            $header = chr($firstByte) . chr($maskBit | 126) . pack('n', $length);
        } else {
            $header = chr($firstByte) . chr($maskBit | 127) . pack('J', $length);
        }

        if (!$mask) {
            return $header . $payload;
        }

        $maskKey = random_bytes(4);
        return $header . $maskKey . self::applyMask($payload, $maskKey);
    }

    /**
     * Read and decode one RFC 6455 frame from `$connection`.
     *
     * Returns `null` on a clean EOF before any header byte arrives.
     *
     * @throws WebSocketError on protocol violations (1002) or oversized payloads (1009)
     */
    public static function readFrame(
        Connection $connection,
        int $maxPayloadBytes,
        float $timeout = 0.0,
        bool $requireMask = true,
    ): ?Frame {
        $first = $connection->read(1, $timeout);
        if ($first === '') {
            return null;
        }
        $second = $connection->readExact(1, $timeout);

        $b1 = ord($first);
        $b2 = ord($second);

        // RFC 6455 §5.2: RSV1-3 must be 0 when no extension is negotiated
        if (($b1 & 0x70) !== 0) {
            throw new WebSocketError('Non-zero RSV bits without negotiated extension', 1002);
        }

        $fin = ($b1 & 0x80) !== 0;
        $opcode = Opcode::tryFrom($b1 & 0x0F);
        if ($opcode === null) {
            throw new WebSocketError('Unknown WebSocket opcode: 0x' . dechex($b1 & 0x0F), 1002);
        }

        $masked = ($b2 & 0x80) !== 0;
        if ($requireMask && !$masked) {
            throw new WebSocketError('Client-to-server WebSocket frames must be masked', 1002);
        }

        $lenByte = $b2 & 0x7F;
        if ($opcode->isControl()) {
            if (!$fin) {
                throw new WebSocketError('Control frames must not be fragmented', 1002);
            }
            if ($lenByte > 125) {
                throw new WebSocketError('Control frame payload exceeds 125 bytes', 1002);
            }
        }

        if ($lenByte === 126) {
            $ext = unpack('nlen', $connection->readExact(2, $timeout));
            $length = (int) $ext['len'];
        } elseif ($lenByte === 127) {
            $extBytes = $connection->readExact(8, $timeout);
            // RFC 6455 §5.2: most significant bit of 64-bit length MUST be 0
            if ((ord($extBytes[0]) & 0x80) !== 0) {
                throw new WebSocketError('Invalid 64-bit payload length (MSB set)', 1002);
            }
            $ext = unpack('Jlen', $extBytes);
            $length = (int) $ext['len'];
        } else {
            $length = $lenByte;
        }

        if ($length > $maxPayloadBytes) {
            throw new WebSocketError("WebSocket frame length {$length} exceeds limit {$maxPayloadBytes}", 1009);
        }

        $maskKey = $masked ? $connection->readExact(4, $timeout) : '';
        $payload = $length > 0 ? $connection->readExact($length, $timeout) : '';

        if ($masked && $payload !== '') {
            $payload = self::applyMask($payload, $maskKey);
        }

        return new Frame($opcode, $payload, $fin);
    }

    /**
     * Apply RFC 6455 4-byte XOR mask using whole-string bitwise XOR (C-level speed).
     */
    public static function applyMask(string $data, string $maskKey): string
    {
        $len = strlen($data);
        if ($len === 0) {
            return '';
        }

        $mask = str_repeat($maskKey, intdiv($len + 3, 4));
        if (strlen($mask) !== $len) {
            $mask = substr($mask, 0, $len);
        }

        return $data ^ $mask;
    }
}
