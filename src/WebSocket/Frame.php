<?php

declare(strict_types=1);

namespace Owner888\Server\WebSocket;

/**
 * Immutable RFC 6455 WebSocket frame / reassembled message.
 */
final readonly class Frame
{
    public function __construct(
        public Opcode $opcode,
        public string $payload = '',
        public bool $fin = true,
    ) {
    }

    public static function text(string $text, bool $fin = true): self
    {
        return new self(Opcode::Text, $text, $fin);
    }

    public static function binary(string $bytes, bool $fin = true): self
    {
        return new self(Opcode::Binary, $bytes, $fin);
    }

    public static function ping(string $payload = ''): self
    {
        return new self(Opcode::Ping, $payload, true);
    }

    public static function pong(string $payload = ''): self
    {
        return new self(Opcode::Pong, $payload, true);
    }

    public static function close(int $code = 1000, string $reason = ''): self
    {
        $payload = pack('n', $code) . $reason;
        return new self(Opcode::Close, $payload, true);
    }

    public function isText(): bool
    {
        return $this->opcode === Opcode::Text;
    }

    public function isBinary(): bool
    {
        return $this->opcode === Opcode::Binary;
    }

    public function isControl(): bool
    {
        return $this->opcode->isControl();
    }

    /**
     * Extract the 2-byte status code from a Close frame, or null if absent.
     */
    public function closeCode(): ?int
    {
        if ($this->opcode !== Opcode::Close || strlen($this->payload) < 2) {
            return null;
        }
        $unpacked = unpack('ncode', substr($this->payload, 0, 2));
        return is_array($unpacked) ? (int) $unpacked['code'] : null;
    }

    /**
     * Extract the UTF-8 reason text from a Close frame.
     */
    public function closeReason(): string
    {
        if ($this->opcode !== Opcode::Close || strlen($this->payload) <= 2) {
            return '';
        }
        return substr($this->payload, 2);
    }
}
