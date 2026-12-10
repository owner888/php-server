<?php

declare(strict_types=1);

namespace Owner888\Server;

use Closure;
use Fiber;
use Owner888\Async\AbortController;
use Owner888\Async\AbortError;
use Owner888\Async\AbortSignal;
use Owner888\Async\AsyncError;
use Owner888\Async\Deferred;
use Owner888\Async\Loop;
use Owner888\Async\Scheduler;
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

    private bool $tlsEnabled = false;

    private readonly AbortController $abortController;

    public readonly AbortSignal $signal;

    public readonly string $remoteAddress;

    /** Whether this connection is currently idle between Keep-Alive requests */
    public bool $idle = false;

    private bool $signalAborted = false;

    /**
     * All in-flight readiness awaits on this connection, settled immediately on `close()`.
     *
     * @var array<int, Closure(?Throwable): void>
     */
    private array $pendingSettles = [];

    /** Persistent read watcher kept armed across Keep-Alive requests (zero kevent churn) */
    private ?string $readWatcher = null;

    private ?Scheduler $readWatcherLoop = null;

    private bool $readLoopIsNative = false;

    private ?Fiber $readFiber = null;

    /** Reusable read timeout timer (avoids timer churn on every Keep-Alive request) */
    private ?string $readTimer = null;

    private float $readTimerAt = 0.0;

    private float $readDeadline = 0.0;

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

    public function scheme(): string
    {
        return $this->tlsEnabled ? 'https' : 'http';
    }

    /** Detect a protocol preface without consuming the bytes from the HTTP parser. */
    public function hasPrefix(string $prefix, float $timeout): bool
    {
        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
        while (true) {
            if (str_starts_with($this->readBuffer, $prefix)) {
                return true;
            }
            if (!str_starts_with($prefix, $this->readBuffer)) {
                return false;
            }
            $chunk = $this->readFromSocket(65536, $this->remainingTimeout($deadline), null);
            if ($chunk === '') {
                return false;
            }
            $this->readBuffer .= $chunk;
        }
    }

    /** Perform an explicit server-side TLS handshake before reading application bytes. */
    public function negotiateTls(TlsConfig $config, bool $http2 = false): ?string
    {
        $this->assertOpen();
        if ($this->tlsEnabled || $this->readBuffer !== '') {
            throw new ServerError('TLS must be negotiated before HTTP parsing');
        }
        $options = [
            'local_cert' => $config->certificate,
            'alpn_protocols' => $http2 ? 'h2,http/1.1' : 'http/1.1',
            'disable_compression' => true,
            'verify_peer' => false, // This listener does not request a client certificate.
            'verify_peer_name' => false,
        ];
        if ($config->privateKey !== null) {
            $options['local_pk'] = $config->privateKey;
        }
        if ($config->passphrase !== null) {
            $options['passphrase'] = $config->passphrase;
        }
        if ($http2) {
            // Restrict TLS 1.2 to forward-secret AEAD suites; TLS 1.3 uses its own suites.
            $options['ciphers'] = 'ECDHE+AESGCM:ECDHE+CHACHA20';
        }
        foreach ($options as $key => $value) {
            if (!stream_context_set_option($this->stream, 'ssl', $key, $value)) {
                throw new ServerError('Unable to configure TLS listener');
            }
        }
        $deadline = microtime(true) + $config->handshakeTimeout;
        while (true) {
            $this->signal->throwIfAborted();
            $this->assertOpen();
            [$done, $warning] = self::capturingWarnings(fn () => stream_socket_enable_crypto(
                $this->stream,
                true,
                STREAM_CRYPTO_METHOD_TLSv1_2_SERVER | STREAM_CRYPTO_METHOD_TLSv1_3_SERVER,
            ));
            if ($done === true) {
                $this->tlsEnabled = true;
                $protocol = stream_get_meta_data($this->stream)['crypto']['alpn_protocol'] ?? null;
                return is_string($protocol) ? $protocol : null;
            }
            if ($done === false) {
                throw new ServerError('TLS handshake failed' . ($warning !== '' ? ': ' . $warning : ''));
            }
            // PHP returns 0 for an incomplete non-blocking handshake. Wait for the peer
            // using the existing scheduler rather than spinning on an always-writable socket.
            $this->awaitReady(false, $this->remainingTimeout($deadline), null);
        }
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

        // Fast path: empty buffer — read one chunk and slice directly without readBuffer copy/churn
        if ($this->readBuffer === '') {
            $chunk = $this->readFromSocket(min(65536, $maxBytes + $delimLen), $timeout, $signal);
            if ($chunk === '') {
                return null;
            }
            $pos = strpos($chunk, $delimiter);
            if ($pos !== false) {
                if ($pos > $maxBytes) {
                    throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
                }
                $after = $pos + $delimLen;
                if ($after < strlen($chunk)) {
                    $this->readBuffer = substr($chunk, $after);
                }
                return substr($chunk, 0, $pos);
            }
            if (strlen($chunk) > $maxBytes) {
                throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
            }
            $this->readBuffer = $chunk;
        }

        $deadline = null;

        while (true) {
            $bufLen = strlen($this->readBuffer);
            $pos = strpos($this->readBuffer, $delimiter);
            if ($pos !== false) {
                if ($pos > $maxBytes) {
                    throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
                }
                $line = substr($this->readBuffer, 0, $pos);
                $after = $pos + $delimLen;
                $this->readBuffer = $after < $bufLen ? substr($this->readBuffer, $after) : '';
                return $line;
            }

            if ($bufLen > $maxBytes) {
                throw new ServerError("Frame exceeded limit of {$maxBytes} bytes");
            }

            if ($deadline === null) {
                $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
                $remaining = $timeout;
            } else {
                $remaining = $this->remainingTimeout($deadline);
            }

            $chunk = $this->readFromSocket(
                min(65536, $maxBytes - $bufLen + $delimLen),
                $remaining,
                $signal,
            );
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
    public function readExact(int $length, float $timeout = 0.0, ?AbortSignal $signal = null, bool $readAhead = false): string
    {
        if ($length <= 0) {
            return '';
        }

        $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;

        while (strlen($this->readBuffer) < $length) {
            $remaining = $this->remainingTimeout($deadline);
            $need = $length - strlen($this->readBuffer);
            // Protocol frame readers can keep the next header/payload in the same bounded buffer.
            $chunk = $this->readFromSocket($readAhead ? 65536 : min(65536, $need), $remaining, $signal);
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

        if ($this->stream === null) {
            throw new ServerError('Connection is closed');
        }
        if ($this->signalAborted) {
            $this->signal->throwIfAborted();
        }
        if ($signal !== null) {
            $signal->throwIfAborted();
        }

        $total = strlen($data);
        $written = @fwrite($this->stream, $data);
        if ($written === $total) {
            return;
        }

        if ($written === false) {
            $err = error_get_last();
            $warning = is_array($err) ? (string) ($err['message'] ?? '') : '';
            $reason = $warning !== '' ? "Write failed: {$warning}" : 'Write failed';
            $this->close($reason);
            throw new ServerError($reason);
        }

        $offset = $written;
        $deadline = null;

        if ($written === 0) {
            if ($this->stream === null || feof($this->stream)) {
                $this->close('Connection closed by peer');
                throw new ServerError('Connection closed by peer');
            }
            $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
            $this->awaitReady(true, $timeout, $signal);
        } elseif ($timeout > 0.0) {
            $deadline = microtime(true) + $timeout;
        }

        while ($offset < $total) {
            if ($this->signalAborted) {
                $this->signal->throwIfAborted();
            }
            if ($signal !== null) {
                $signal->throwIfAborted();
            }
            if ($this->stream === null) {
                throw new ServerError('Connection is closed');
            }

            $slice = $offset === 0 ? $data : substr($data, $offset);
            $written = @fwrite($this->stream, $slice);

            if ($written === false) {
                $err = error_get_last();
                $warning = is_array($err) ? (string) ($err['message'] ?? '') : '';
                $reason = $warning !== '' ? "Write failed: {$warning}" : 'Write failed';
                $this->close($reason);
                throw new ServerError($reason);
            }

            if ($written > 0) {
                $offset += $written;
                if ($offset >= $total) {
                    return;
                }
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

            if ($deadline === null) {
                $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
                $remaining = $timeout;
            } else {
                $remaining = $this->remainingTimeout($deadline);
            }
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
        $this->signalAborted = true;
        $this->abortController->abort($reason);

        // Cancel persistent read watcher & reusable timer BEFORE closing the stream
        if ($this->readWatcher !== null && $this->readWatcherLoop !== null) {
            $this->readWatcherLoop->cancel($this->readWatcher);
            $this->readWatcher = null;
        }
        if ($this->readTimer !== null && $this->readWatcherLoop !== null) {
            $this->readWatcherLoop->cancel($this->readTimer);
            $this->readTimer = null;
            $this->readTimerAt = 0.0;
        }
        $this->readWatcherLoop = null;

        // Wake any Fiber currently suspended on the persistent read fast path
        $readFiber = $this->readFiber;
        $this->readFiber = null;
        $this->readDeadline = 0.0;

        // Cancel all watchers and wake suspended Fibers BEFORE closing the stream
        $settles = $this->pendingSettles;
        $this->pendingSettles = [];
        $error = new ServerError($reason);
        foreach ($settles as $settle) {
            $settle($error);
        }
        if ($readFiber !== null && $readFiber->isSuspended()) {
            $readFiber->throw($error);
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
    private function readFromSocket(
        int $maxBytes,
        float $timeout,
        ?AbortSignal $signal,
    ): string {
        $deadline = null;

        while (true) {
            if ($this->signalAborted) {
                $this->signal->throwIfAborted();
            }
            if ($signal !== null) {
                $signal->throwIfAborted();
            }
            if ($this->stream === null) {
                throw new ServerError('Connection is closed');
            }

            $data = @fread($this->stream, $maxBytes);

            if ($data === false) {
                $err = error_get_last();
                $warning = is_array($err) ? (string) ($err['message'] ?? '') : '';
                $reason = $warning !== '' ? "Read failed: {$warning}" : 'Read failed';
                $this->close($reason);
                throw new ServerError($reason);
            }

            if ($data !== '') {
                return $data;
            }

            if ($this->stream === null || feof($this->stream)) {
                $this->signalAborted = true;
                $this->abortController->abort('Peer closed connection');
                return '';
            }

            if ($deadline === null) {
                $deadline = $timeout > 0.0 ? microtime(true) + $timeout : 0.0;
                $remaining = $timeout;
            } else {
                $remaining = $this->remainingTimeout($deadline);
            }
            if ($signal === null) {
                $this->awaitReadableFast($remaining, $deadline);
            } else {
                $this->awaitReady(false, $remaining, $signal);
            }
        }
    }

    /**
     * Zero-allocation persistent-watcher read suspend used on Keep-Alive hot paths.
     * Keeps one `onReadable` registration + reusable timeout timer for the connection lifetime.
     */
    private function awaitReadableFast(float $timeout, float $deadline): void
    {
        $this->assertOpen();
        $fiber = Fiber::getCurrent();
        if ($fiber === null) {
            throw new AsyncError('Connection::read() must be called inside a coroutine');
        }

        $loop = Loop::scheduler();
        if ($this->readWatcherLoop !== $loop) {
            $this->readWatcher = null;
            $this->readTimer = null;
            $this->readTimerAt = 0.0;
            $this->readWatcherLoop = $loop;
            $this->readLoopIsNative = $loop instanceof Loop;
        }

        if ($this->readWatcher === null) {
            $this->readWatcher = $loop->onReadable($this->stream, function () use ($loop): void {
                $waiter = $this->readFiber;
                if ($waiter === null) {
                    // Self-disarm if unread pipelined bytes arrive while handler is busy (prevents level-triggered spin)
                    if ($this->readWatcher !== null) {
                        $loop->cancel($this->readWatcher);
                        $this->readWatcher = null;
                    }
                    return;
                }
                $this->readFiber = null;
                $this->readDeadline = 0.0;
                if ($waiter->isSuspended()) {
                    $waiter->resume();
                }
            });
        }

        if ($timeout > 0.0) {
            $this->readDeadline = $deadline;
            // Only arm or shorten the reusable timer; never churn timers on every Keep-Alive request
            if ($this->readTimer === null || $deadline < $this->readTimerAt) {
                if ($this->readTimer !== null) {
                    $loop->cancel($this->readTimer);
                    $this->readTimer = null;
                }
                $this->armReadTimer($loop, $timeout, $deadline);
            }
        } else {
            $this->readDeadline = 0.0;
        }

        $this->readFiber = $fiber;
        if (!$this->readLoopIsNative || !$loop->watchingStalls) {
            Fiber::suspend();
            return;
        }
        /** @var Loop $loop */
        $loop->noteSuspend();
        try {
            Fiber::suspend();
        } finally {
            $this->readFiber = null;
            $this->readDeadline = 0.0;
            $loop->noteResume();
        }
    }

    private function armReadTimer(Scheduler $loop, float $delay, float $targetAt): void
    {
        $this->readTimerAt = $targetAt;
        $this->readTimer = $loop->delay($delay, function () use ($loop): void {
            $this->readTimer = null;
            $this->readTimerAt = 0.0;
            $waiter = $this->readFiber;
            if ($waiter === null || $this->readDeadline <= 0.0) {
                return;
            }
            $now = microtime(true);
            $remaining = $this->readDeadline - $now;
            if ($remaining > 0.001) {
                // Connection was active since timer was armed; re-arm for actual remaining deadline
                $this->armReadTimer($loop, $remaining, $this->readDeadline);
                return;
            }
            $this->readFiber = null;
            $this->readDeadline = 0.0;
            if ($waiter->isSuspended()) {
                $waiter->throw(new ServerError('Connection I/O timed out'));
            }
        });
    }

    private function awaitReady(bool $forWriting, float $timeout, ?AbortSignal $signal): void
    {
        $this->assertOpen();
        $loop = Loop::scheduler();
        $deferred = new Deferred();
        $watcher = null;
        $timer = null;
        $extAbortListener = null;

        $key = spl_object_id($deferred);

        $settle = function (?Throwable $error) use (
            $key,
            $loop,
            $deferred,
            $signal,
            &$watcher,
            &$timer,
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
