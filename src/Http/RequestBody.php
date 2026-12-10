<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Generator;
use IteratorAggregate;
use JsonException;
use LogicException;
use Owner888\Server\Connection;

/**
 * Streaming HTTP request body (HTTP/1.1 fixed/chunked or HTTP/2 DATA).
 *
 * Iterate it chunk by chunk for constant-memory streaming, or call `all()` / `json()`
 * for ordinary API payloads.
 *
 * @implements IteratorAggregate<int, string>
 */
final class RequestBody implements IteratorAggregate
{
    private bool $started = false;

    private bool $consumed = false;

    private int $bytesRead = 0;

    private function __construct(
        private readonly ?Connection $connection,
        private readonly ?int $contentLength,
        private readonly bool $chunked,
        private readonly int $maxBytes,
        private readonly float $timeout,
        private ?string $inlineContent = null,
        private readonly ?\Closure $streamSource = null,
    ) {
        if ($streamSource === null && $inlineContent === null && !$chunked && ($contentLength === null || $contentLength === 0)) {
            $this->consumed = true;
        }
    }

    private static ?self $emptyInstance = null;

    public static function empty(): self
    {
        return self::$emptyInstance ??= new self(null, 0, false, 0, 0.0);
    }

    /** Create an in-memory request body from a string (for tests or synthetic requests). */
    public static function fromString(string $content): self
    {
        if ($content === '') {
            return self::empty();
        }
        $len = strlen($content);
        return new self(null, $len, false, $len, 0.0, $content);
    }

    /** @param \Closure(): iterable<string> $source */
    public static function fromStream(\Closure $source, int $maxBytes): self
    {
        return new self(null, null, false, $maxBytes, 0.0, streamSource: $source);
    }

    public static function fixed(Connection $connection, int $length, int $maxBytes, float $timeout): self
    {
        return new self($connection, $length, false, $maxBytes, $timeout);
    }

    public static function chunked(Connection $connection, int $maxBytes, float $timeout): self
    {
        return new self($connection, null, true, $maxBytes, $timeout);
    }

    public function isConsumed(): bool
    {
        return $this->consumed;
    }

    public function bytesRead(): int
    {
        return $this->bytesRead;
    }

    /**
     * @return Generator<int, string>
     */
    #[\Override]
    public function getIterator(): Generator
    {
        if ($this->consumed) {
            return;
        }
        if ($this->started) {
            throw new LogicException('RequestBody stream can only be iterated once');
        }
        $this->started = true;

        if ($this->streamSource !== null) {
            foreach (($this->streamSource)() as $chunk) {
                $this->bytesRead += strlen($chunk);
                if ($this->bytesRead > $this->maxBytes) {
                    throw new ProtocolException(413, 'Request body exceeds configured limit');
                }
                yield $chunk;
            }
            $this->consumed = true;
            return;
        }

        if ($this->inlineContent !== null) {
            $content = $this->inlineContent;
            $this->inlineContent = null;
            $this->bytesRead = strlen($content);
            $this->consumed = true;
            yield $content;
            return;
        }

        if ($this->connection === null) {
            $this->consumed = true;
            return;
        }

        if ($this->chunked) {
            yield from $this->readChunked($this->connection);
        } else {
            yield from $this->readFixed($this->connection, $this->contentLength ?? 0);
        }

        $this->consumed = true;
    }

    /**
     * Read the entire request body into a string.
     */
    public function all(): string
    {
        $buffer = '';
        foreach ($this as $chunk) {
            $buffer .= $chunk;
        }
        return $buffer;
    }

    /**
     * Decode the entire request body as JSON.
     *
     * @throws JsonException
     */
    public function json(bool $associative = true): mixed
    {
        $raw = $this->all();
        if ($raw === '') {
            return null;
        }

        return json_decode($raw, $associative, 512, JSON_THROW_ON_ERROR);
    }

    /**
     * Drain unread body bytes so a Keep-Alive connection can safely serve the next request.
     *
     * Returns `true` if the body is now cleanly drained, or `false` if too large / already
     * partially consumed in an unsafe state (caller should close the connection).
     */
    public function drain(int $maxDrainBytes = 65536): bool
    {
        if ($this->consumed) {
            return true;
        }
        if ($this->started) {
            return false;
        }
        if (!$this->chunked && ($this->contentLength ?? 0) > $maxDrainBytes) {
            return false;
        }

        $drained = 0;
        foreach ($this as $chunk) {
            $drained += strlen($chunk);
            if ($drained > $maxDrainBytes) {
                return false;
            }
        }

        return $this->consumed;
    }

    /** @return Generator<int, string> */
    private function readFixed(Connection $conn, int $length): Generator
    {
        if ($length > $this->maxBytes) {
            throw new ProtocolException(413, "Request body exceeds limit of {$this->maxBytes} bytes");
        }

        $remaining = $length;
        $deadline = $this->timeout > 0.0 ? microtime(true) + $this->timeout : 0.0;

        while ($remaining > 0) {
            $timeout = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
            $chunk = $conn->read(min(65536, $remaining), $timeout);
            if ($chunk === '') {
                throw new ProtocolException(400, 'Unexpected EOF while reading request body');
            }
            $len = strlen($chunk);
            $remaining -= $len;
            $this->bytesRead += $len;
            yield $chunk;
        }
    }

    /** @return Generator<int, string> */
    private function readChunked(Connection $conn): Generator
    {
        $deadline = $this->timeout > 0.0 ? microtime(true) + $this->timeout : 0.0;

        while (true) {
            $timeout = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
            $sizeLine = $conn->readUntil("\r\n", 1024, $timeout);
            if ($sizeLine === null) {
                throw new ProtocolException(400, 'Unexpected EOF in chunked request body');
            }

            // Strip optional chunk extensions (;key=val)
            $semiPos = strpos($sizeLine, ';');
            $hex = trim($semiPos !== false ? substr($sizeLine, 0, $semiPos) : $sizeLine);
            if ($hex === '' || !ctype_xdigit($hex)) {
                throw new ProtocolException(400, 'Invalid chunk size in chunked request body');
            }

            $chunkSize = (int) hexdec($hex);
            if ($chunkSize === 0) {
                // Consume optional trailer headers up to terminating empty line
                while (true) {
                    $timeout = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
                    $trailer = $conn->readUntil("\r\n", 4096, $timeout);
                    if ($trailer === null) {
                        throw new ProtocolException(400, 'Unexpected EOF in chunked trailers');
                    }
                    if ($trailer === '') {
                        break;
                    }
                }
                return;
            }

            if ($this->bytesRead + $chunkSize > $this->maxBytes) {
                throw new ProtocolException(413, "Chunked request body exceeds limit of {$this->maxBytes} bytes");
            }

            $remaining = $chunkSize;
            while ($remaining > 0) {
                $timeout = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
                $slice = $conn->readExact(min(65536, $remaining), $timeout);
                $len = strlen($slice);
                $remaining -= $len;
                $this->bytesRead += $len;
                yield $slice;
            }

            $timeout = $deadline > 0.0 ? max(0.001, $deadline - microtime(true)) : 0.0;
            $crlf = $conn->readExact(2, $timeout);
            if ($crlf !== "\r\n") {
                throw new ProtocolException(400, 'Missing CRLF after chunk payload');
            }
        }
    }
}
