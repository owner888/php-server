<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Owner888\Server\ServerError;

/**
 * Atomic PID file manager with liveness probing to prevent duplicate master processes.
 */
final class PidFile
{
    public function __construct(
        public readonly string $path,
    ) {
    }

    /**
     * Read the integer PID stored on disk, or `null` if missing/corrupt.
     */
    public function read(): ?int
    {
        if (!is_file($this->path) || !is_readable($this->path)) {
            return null;
        }
        $raw = trim((string) file_get_contents($this->path));
        if ($raw === '' || !ctype_digit($raw)) {
            return null;
        }
        $pid = (int) $raw;
        return $pid > 0 ? $pid : null;
    }

    /**
     * Return the running PID if the recorded process is still alive, or `null` otherwise.
     */
    public function runningPid(): ?int
    {
        $pid = $this->read();
        if ($pid === null) {
            return null;
        }
        return self::isProcessAlive($pid) ? $pid : null;
    }

    /**
     * Atomically write `$pid` to disk, refusing if another live process already owns this PID file.
     */
    public function acquire(?int $pid = null): void
    {
        $targetPid = $pid ?? getmypid();
        if (!is_int($targetPid) || $targetPid <= 0) {
            throw new ServerError('Unable to determine current process ID');
        }

        $existing = $this->runningPid();
        if ($existing !== null && $existing !== $targetPid) {
            throw new ServerError("Server is already running with PID {$existing} ({$this->path})");
        }

        $dir = dirname($this->path);
        if (!is_dir($dir) && !mkdir($dir, 0775, true) && !is_dir($dir)) {
            throw new ServerError("Failed to create PID directory: {$dir}");
        }

        $tmp = $this->path . '.tmp.' . $targetPid;
        if (file_put_contents($tmp, "{$targetPid}\n", LOCK_EX) === false) {
            throw new ServerError("Failed to write temporary PID file: {$tmp}");
        }
        if (!rename($tmp, $this->path)) {
            if (is_file($tmp)) {
                unlink($tmp);
            }
            throw new ServerError("Failed to atomically move PID file into place: {$this->path}");
        }
    }

    /**
     * Remove the PID file only if it still belongs to `$expectedPid` (defaults to current PID).
     */
    public function release(?int $expectedPid = null): void
    {
        $owner = $expectedPid ?? getmypid();
        $recorded = $this->read();
        if ($recorded !== null && $recorded === $owner && is_file($this->path)) {
            unlink($this->path);
        }
    }

    public static function isProcessAlive(int $pid): bool
    {
        if ($pid <= 0) {
            return false;
        }
        if (function_exists('posix_kill')) {
            return posix_kill($pid, 0);
        }
        return false;
    }
}
