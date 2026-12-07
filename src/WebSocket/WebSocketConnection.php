<?php

declare(strict_types=1);

namespace Owner888\Server\WebSocket;

use Closure;
use Generator;
use Owner888\Async\AbortSignal;
use Owner888\Async\Mutex;
use Owner888\Server\Connection;
use Owner888\Server\ServerError;
use Throwable;

/**
 * Fiber-native server-side RFC 6455 WebSocket connection.
 *
 * - Full-duplex safe: concurrent Fibers writing frames are serialized via `Mutex` while
 *   inheriting kernel backpressure from `Connection::write()`.
 * - Transparently reassembles fragmented messages, answers Ping with Pong, enforces UTF-8
 *   on Text frames (1007) and payload size limits (1009), and completes Close handshakes.
 */
final class WebSocketConnection
{
    public const int DEFAULT_MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

    public readonly AbortSignal $signal;

    public readonly string $remoteAddress;

    private readonly Mutex $writeMutex;

    private bool $closeSent = false;

    private ?int $closeCode = null;

    private string $closeReason = '';

    /** @var ?Closure(string): (bool|void) */
    private ?Closure $onPing = null;

    /** @var ?Closure(string): void */
    private ?Closure $onPong = null;

    public function __construct(
        private readonly Connection $connection,
        private readonly float $writeTimeout = 30.0,
        private readonly int $maxMessageBytes = self::DEFAULT_MAX_MESSAGE_BYTES,
        public readonly ?string $subprotocol = null,
    ) {
        $this->signal = $connection->signal;
        $this->remoteAddress = $connection->remoteAddress;
        $this->writeMutex = new Mutex();
    }

    public function isOpen(): bool
    {
        return $this->connection->isOpen() && !$this->closeSent;
    }

    public function closeCode(): ?int
    {
        return $this->closeCode;
    }

    public function closeReason(): string
    {
        return $this->closeReason;
    }

    /**
     * Register an optional callback invoked when a Ping control frame arrives.
     *
     * Returning `false` suppresses the automatic RFC 6455 Pong reply so the handler can
     * send a custom Pong or close the connection; returning `void`/`true` keeps automatic Pong.
     *
     * @param ?Closure(string): (bool|void) $callback
     */
    public function onPing(?Closure $callback): void
    {
        $this->onPing = $callback;
    }

    /**
     * Register an optional callback invoked when a Pong control frame arrives.
     *
     * @param ?Closure(string): void $callback
     */
    public function onPong(?Closure $callback): void
    {
        $this->onPong = $callback;
    }

    /**
     * Receive the next complete data message (`Opcode::Text` or `Opcode::Binary`),
     * or `null` once the peer closes the connection.
     *
     * Control frames (Ping / Pong / Close) are handled automatically according to RFC 6455.
     *
     * @throws WebSocketError on protocol violation (1002), invalid UTF-8 (1007), or oversized message (1009)
     */
    public function receive(float $timeout = 0.0): ?Frame
    {
        if (!$this->connection->isOpen()) {
            return null;
        }

        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
        $fragOpcode = null;
        $fragPayload = '';

        try {
            while ($this->connection->isOpen()) {
                $remaining = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
                $frame = FrameCodec::readFrame($this->connection, $this->maxMessageBytes, $remaining, requireMask: true);

                if ($frame === null) {
                    $this->closeCode ??= 1006;
                    $this->connection->close('WebSocket peer EOF');
                    return null;
                }

                // Control frames may arrive interleaved inside fragmented messages (RFC 6455 §5.4)
                if ($frame->opcode === Opcode::Ping) {
                    $autoPong = true;
                    if ($this->onPing !== null) {
                        $autoPong = ($this->onPing)($frame->payload) !== false;
                    }
                    if ($autoPong && $this->isOpen()) {
                        $this->pong($frame->payload);
                    }
                    continue;
                }

                if ($frame->opcode === Opcode::Pong) {
                    if ($this->onPong !== null) {
                        ($this->onPong)($frame->payload);
                    }
                    continue;
                }

                if ($frame->opcode === Opcode::Close) {
                    $this->handlePeerClose($frame);
                    return null;
                }

                if ($frame->opcode === Opcode::Continuation) {
                    if ($fragOpcode === null) {
                        throw new WebSocketError('Unexpected continuation frame without initial fragment', 1002);
                    }
                    if (strlen($fragPayload) + strlen($frame->payload) > $this->maxMessageBytes) {
                        throw new WebSocketError("Fragmented message exceeds limit of {$this->maxMessageBytes} bytes", 1009);
                    }
                    $fragPayload .= $frame->payload;
                    if (!$frame->fin) {
                        continue;
                    }
                    $opcode = $fragOpcode;
                    $payload = $fragPayload;
                    $fragOpcode = null;
                    $fragPayload = '';
                } else {
                    // Text or Binary
                    if ($fragOpcode !== null) {
                        throw new WebSocketError('Unexpected data frame before previous fragmented message completed', 1002);
                    }
                    if (!$frame->fin) {
                        $fragOpcode = $frame->opcode;
                        $fragPayload = $frame->payload;
                        continue;
                    }
                    $opcode = $frame->opcode;
                    $payload = $frame->payload;
                }

                if ($opcode === Opcode::Text && !self::isValidUtf8($payload)) {
                    throw new WebSocketError('Invalid UTF-8 in WebSocket text frame', 1007);
                }

                return new Frame($opcode, $payload, true);
            }
        } catch (WebSocketError $e) {
            $this->failWithClose($e->closeCode, $e->getMessage());
            throw $e;
        }

        return null;
    }

    /**
     * Convenience Generator iterating over all incoming data frames until closed.
     *
     * @return Generator<int, Frame>
     */
    public function messages(float $timeout = 0.0): Generator
    {
        while (($frame = $this->receive($timeout)) !== null) {
            yield $frame;
        }
    }

    public function sendText(string $text): void
    {
        $this->sendFrame(Frame::text($text));
    }

    public function sendBinary(string $bytes): void
    {
        $this->sendFrame(Frame::binary($bytes));
    }

    public function ping(string $payload = ''): void
    {
        $this->sendFrame(Frame::ping($payload));
    }

    public function pong(string $payload = ''): void
    {
        $this->sendFrame(Frame::pong($payload));
    }

    /**
     * Serialize frame writes across concurrent Fibers while preserving native backpressure.
     */
    public function sendFrame(Frame $frame): void
    {
        if (!$this->connection->isOpen()) {
            throw new ServerError('WebSocket connection is closed');
        }

        $wire = FrameCodec::encode($frame, mask: false);
        $this->writeMutex->lock($this->signal);
        try {
            if (!$this->connection->isOpen()) {
                throw new ServerError('WebSocket connection is closed');
            }
            $this->connection->write($wire, $this->writeTimeout);
        } finally {
            $this->writeMutex->unlock();
        }
    }

    /**
     * Send an RFC 6455 Close control frame (if not already sent) and close the TCP connection.
     */
    public function close(int $code = 1000, string $reason = ''): void
    {
        if ($this->closeCode === null) {
            $this->closeCode = $code;
            $this->closeReason = $reason;
        }

        if (!$this->closeSent && $this->connection->isOpen()) {
            $this->closeSent = true;
            // Control frame payload must be <= 125 bytes (2 bytes code + <= 123 bytes reason)
            $safeReason = strlen($reason) > 123 ? substr($reason, 0, 123) : $reason;
            try {
                $this->sendFrame(Frame::close($code, $safeReason));
            } catch (Throwable) {
                // Peer may already be gone
            }
        }

        $this->connection->close("WebSocket closed ({$code})");
    }

    private function handlePeerClose(Frame $frame): void
    {
        $len = strlen($frame->payload);
        if ($len === 1) {
            throw new WebSocketError('Invalid 1-byte Close frame payload', 1002);
        }

        $code = 1005;
        $reason = '';
        if ($len >= 2) {
            $parsed = $frame->closeCode() ?? 1002;
            if (!self::isValidCloseCode($parsed)) {
                throw new WebSocketError("Invalid WebSocket close status code: {$parsed}", 1002);
            }
            $reason = $frame->closeReason();
            if ($reason !== '' && !self::isValidUtf8($reason)) {
                throw new WebSocketError('Invalid UTF-8 in WebSocket close reason', 1007);
            }
            $code = $parsed;
        }

        $this->closeCode = $code;
        $this->closeReason = $reason;

        // Echo back a valid close frame (never echo reserved 1005/1006 on the wire)
        $replyCode = $len >= 2 ? $code : 1000;
        $this->close($replyCode, '');
    }

    private function failWithClose(int $code, string $reason): void
    {
        $this->closeCode = $code;
        $this->closeReason = $reason;
        $this->close($code, $reason);
    }

    private static function isValidUtf8(string $bytes): bool
    {
        return $bytes === '' || preg_match('//u', $bytes) === 1;
    }

    /**
     * RFC 6455 §7.4.1 valid status codes received on the wire.
     */
    private static function isValidCloseCode(int $code): bool
    {
        if ($code >= 3000 && $code <= 4999) {
            return true;
        }

        return in_array($code, [1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011], true);
    }
}
