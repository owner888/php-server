<?php

declare(strict_types=1);

namespace Owner888\Server;

use Closure;
use Owner888\Async\AbortController;
use Owner888\Async\AbortError;
use Owner888\Async\AbortSignal;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Throwable;

/**
 * Fiber-native non-blocking TCP connection on the server side.
 *
 * Reads and writes suspend the calling Fiber directly on `Loop::scheduler()` (PHP 8.6 `Io\Poll`
 * epoll/kqueue or `stream_select` fallback). Backpressure propagates naturally to callers of
 * `write()`, and peer EOF or `close()` immediately aborts `$this->signal`.
 */
final class Connection
{
    /** @var resource|null */
    private mixed $stream;

    private string $readBuffer = '';

    private readonly AbortController $abortController;

    public readonly AbortSignal $signal;

    public readonly string $remoteAddress;

    /**
     * All in-flight readiness awaits on this connection, settled immediately on `close()`.
     *
     * @var array<int, Closure(?Throwable): void>
     */
    private array $pendingSettles = [];

    /** @param resource $stream */
    public function __construct(mixed $stream, ?string $remoteAddress = null)
    {
        stream_set_blocking($stream, false);
        $this->stream = $stream;
        $this->abortController = new AbortController();
        $this->signal = $this->abortController->signal;

        if ($remoteAddress !== null) {
            $this->remoteAddress = $remoteAddress;
        } else {
            [$peer] = self::capturingWarnings(static fn () => stream_socket_get_name($stream, true));
            $this->remoteAddress = is_string($peer) ? $peer : '';
        }
    }

    public function isOpen(): bool
    {
        return $this->stream !== null;
    }

    public function hasBufferedData(): bool
    {
        return $this->readBuffer !== '';
    }

    /**
     * Read up to `$maxBytes` bytes. Returns `''` on clean peer EOF.
     */
    public function read(int $maxBytes = 65536, float $timeout = 0.0, ?AbortSignal $signal = null): string
    {
        if ($maxBytes <= 0) {
            return '';
        }

        if ($this->readBuffer !== '') {
            if (strlen($this->readBuffer) <= $maxBytes) {
                $chunk = $this->readBuffer;
                $this->readBuffer = '';
                return $chunk;
            }
            $chunk = substr($this->readBuffer, 0, $maxBytes);
            $this->readBuffer = substr($this->readBuffer, $maxBytes);
            return $chunk;
        }

        return $this->readFromSocket($maxBytes, $timeout, $signal);
    }

    /**
     * Read until `$delimiter` is encountered, returning the bytes BEFORE `$delimiter`
     * (consuming `$delimiter`). Returns `null` on clean EOF before any bytes arrived.
     *
     * @throws ServerError on truncated EOF, timeout, or exceeding `$maxBytes`
     */
    public function readUntil(
        string $delimiter,
        int $maxBytes,
        float $timeout = 0.0,
        ?AbortSignal $signal = null,
    ): ?string {
        $delimLen = strlen($delimiter);
        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;

        while (true) {
            $pos = strpos($this->readBuffer, $delimiter);
            if ($pos !== false) {
                if ($pos > $maxBytes) {
                    throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
                }
                $line = substr($this->readBuffer, 0, $pos);
                $this->readBuffer = substr($this->readBuffer, $pos + $delimLen);
                return $line;
            }

            if (strlen($this->readBuffer) > $maxBytes) {
                throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
            }

            $remaining = $this->remainingTimeout($deadline);
            $chunk = $this->readFromSocket(min(65536, $maxBytes - strlen($this->readBuffer) + $delimLen), $remaining, $signal);
            if ($chunk === '') {
                if ($this->readBuffer === '') {
                    return null;
                }
                throw new ServerError('Unexpected EOF while reading frame');
            }

            $this->readBuffer .= $chunk;
        }
    }

    /**
     * Read exactly `$length` bytes from buffer + socket.
     *
     * @throws ServerError on premature EOF or timeout
     */
    public function readExact(int $length, float $timeout = 0.0, ?AbortSignal $signal = null): string
    {
        if ($length <= 0) {
            return '';
        }

        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;

        while (strlen($this->readBuffer) < $length) {
            $remaining = $this->remainingTimeout($deadline);
            $need = $length - strlen($this->readBuffer);
            $chunk = $this->readFromSocket(min(65536, $need), $remaining, $signal);
            if ($chunk === '') {
                throw new ServerError("Unexpected EOF: needed {$length} bytes, got " . strlen($this->readBuffer));
            }
            $this->readBuffer .= $chunk;
        }

        if (strlen($this->readBuffer) === $length) {
            $data = $this->readBuffer;
            $this->readBuffer = '';
            return $data;
        }

        $data = substr($this->readBuffer, 0, $length);
        $this->readBuffer = substr($this->readBuffer, $length);
        return $data;
    }

    /**
     * Write all bytes of `$data`, suspending on OS send-buffer backpressure.
     *
     * @throws ServerError on peer disconnect, write failure, or stall timeout
     */
    public function write(string $data, float $timeout = 30.0, ?AbortSignal $signal = null): void
    {
        if ($data === '') {
            return;
        }

        $this->assertOpen();
        $total = strlen($data);
        $offset = 0;
        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;

        while ($offset < $total) {
            $this->signal->throwIfAborted();
            $signal?->throwIfAborted();
            $this->assertOpen();

            $slice = $offset === 0 ? $data : substr($data, $offset);
            [$written, $warning] = self::capturingWarnings(
                fn () => fwrite($this->stream, $slice),
            );

            if ($written === false) {
                $reason = $warning !== '' ? "Write failed: {$warning}" : 'Write failed';
                $this->close($reason);
                throw new ServerError($reason);
            }

            if ($written > 0) {
                $offset += $written;
                if ($timeout > 0.0) {
                    $deadline = microtime(true) + $timeout;
                }
                continue;
            }

            // fwrite returned 0: either peer closed or kernel send buffer is full
            if ($this->stream === null || feof($this->stream)) {
                $this->close('Connection closed by peer');
                throw new ServerError('Connection closed by peer');
            }

            $remaining = $this->remainingTimeout($deadline);
            $this->awaitReady(true, $remaining, $signal);
        }
    }

    /**
     * Close the TCP stream, abort `$this->signal`, and wake any suspended awaits.
     *
     * Must cancel all loop watchers BEFORE `fclose()` so `Io\Poll` / `stream_select`
     * never observes a closed descriptor.
     */
    public function close(string $reason = 'Connection closed'): void
    {
        $this->abortController->abort($reason);

        // Cancel all watchers and wake suspended Fibers BEFORE closing the stream
        $settles = $this->pendingSettles;
        $this->pendingSettles = [];
        $error = new ServerError($reason);
        foreach ($settles as $settle) {
            $settle($error);
        }

        if ($this->stream !== null) {
            $stream = $this->stream;
            $this->stream = null;
            self::capturingWarnings(static fn () => fclose($stream));
        }
    }

    /**
     * Read directly from the non-blocking socket, suspending when no bytes are ready yet.
     */
    private function readFromSocket(int $maxBytes, float $timeout, ?AbortSignal $signal): string
    {
        $this->assertOpen();
        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;

        while (true) {
            $this->signal->throwIfAborted();
            $signal?->throwIfAborted();
            $this->assertOpen();

            [$data, $warning] = self::capturingWarnings(
                fn () => fread($this->stream, $maxBytes),
            );

            if ($data === false) {
                $reason = $warning !== '' ? "Read failed: {$warning}" : 'Read failed';
                $this->close($reason);
                throw new ServerError($reason);
            }

            if ($data !== '') {
                return $data;
            }

            if ($this->stream === null || feof($this->stream)) {
                $this->abortController->abort('Peer closed connection');
                return '';
            }

            $remaining = $this->remainingTimeout($deadline);
            $this->awaitReady(false, $remaining, $signal);
        }
    }

    private function awaitReady(bool $forWriting, float $timeout, ?AbortSignal $signal): void
    {
        $this->assertOpen();
        $loop = Loop::scheduler();
        $deferred = new Deferred();
        $watcher = null;
        $timer = null;
        $connAbortListener = null;
        $extAbortListener = null;

        $key = spl_object_id($deferred);

        $settle = function (?Throwable $error) use (
            $key,
            $loop,
            $deferred,
            $signal,
            &$watcher,
            &$timer,
            &$connAbortListener,
            &$extAbortListener,
        ): void {
            if ($deferred->isComplete()) {
                return;
            }

            if ($watcher !== null) {
                $loop->cancel($watcher);
            }
            if ($timer !== null) {
                $loop->cancel($timer);
            }
            if ($connAbortListener !== null) {
                $this->signal->removeListener($connAbortListener);
            }
            if ($extAbortListener !== null && $signal !== null) {
                $signal->removeListener($extAbortListener);
            }

            unset($this->pendingSettles[$key]);

            if ($error !== null) {
                $deferred->error($error);
                return;
            }
            $deferred->complete(null);
        };

        $this->pendingSettles[$key] = $settle;
        $ready = static fn () => $settle(null);

        $watcher = $forWriting
            ? $loop->onWritable($this->stream, $ready)
            : $loop->onReadable($this->stream, $ready);

        if ($timeout > 0.0) {
            $timer = $loop->delay($timeout, static fn () => $settle(
                new ServerError(sprintf('Connection I/O timed out after %.2fs', $timeout)),
            ));
        }

        $connAbortListener = $this->signal->onAbort(static fn (string $reason) => $settle(new AbortError($reason)));
        if ($signal !== null) {
            $extAbortListener = $signal->onAbort(static fn (string $reason) => $settle(new AbortError($reason)));
        }

        $deferred->future->await();
    }

    private function remainingTimeout(float $deadline): float
    {
        if ($deadline <= 0.0) {
            return 0.0;
        }
        $remaining = $deadline - microtime(true);
        if ($remaining <= 0.0) {
            throw new ServerError('Connection I/O timed out');
        }
        return $remaining;
    }

    private function assertOpen(): void
    {
        if ($this->stream === null) {
            throw new ServerError('Connection is closed');
        }
    }

    /**
     * Execute `$fn` capturing PHP warnings without `@`.
     *
     * @return array{0: mixed, 1: string}
     */
    private static function capturingWarnings(Closure $fn): array
    {
        $warning = '';
        set_error_handler(static function (int $severity, string $message) use (&$warning): bool {
            $warning = $message;
            return true;
        });
        try {
            return [$fn(), $warning];
        } finally {
            restore_error_handler();
        }
    }
}
