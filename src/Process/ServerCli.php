<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerError;
use Throwable;

/**
 * Production CLI runner supporting `start [-d]`, `stop`, `reload`, `restart [-d]`, and `status`.
 */
final class ServerCli
{
    /**
     * Execute a CLI command and return a POSIX exit code (0 = success, non-zero = error).
     *
     * @param list<string> $argv
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(int): void $onWorkerStart
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param ?Closure(string): void $onOutput Custom output sink (defaults to STDOUT)
     */
    public static function run(
        array $argv,
        Closure $handler,
        SupervisorConfig $config,
        ?Closure $onWorkerStart = null,
        ?Closure $onError = null,
        ?Closure $onOutput = null,
    ): int {
        $script = $argv[0] ?? 'server.php';
        $command = strtolower((string) ($argv[1] ?? 'help'));
        $flags = array_slice($argv, 2);
        $daemon = in_array('-d', $flags, true) || in_array('--daemon', $flags, true);

        $write = $onOutput ?? static function (string $line): void {
            fwrite(STDOUT, $line . "\n");
        };

        $pidPath = $config->pidFile ?? (sys_get_temp_dir() . '/php-server-' . $config->server->port . '.pid');
        $effectiveConfig = new SupervisorConfig(
            server: $config->server,
            workers: $config->workers,
            pidFile: $pidPath,
            logFile: $config->logFile,
            daemonize: $daemon || $config->daemonize,
            readyTimeout: $config->readyTimeout,
            stopTimeout: $config->stopTimeout,
            restartBackoff: $config->restartBackoff,
        );
        $pidFile = new PidFile($pidPath);

        return match ($command) {
            'start' => self::handleStart($handler, $effectiveConfig, $pidFile, $onWorkerStart, $onError, $write),
            'stop' => self::handleStop($pidFile, $effectiveConfig->stopTimeout, $write),
            'reload' => self::handleReload($pidFile, $write),
            'restart' => self::handleRestart($handler, $effectiveConfig, $pidFile, $onWorkerStart, $onError, $write),
            'status' => self::handleStatus($pidFile, $effectiveConfig, $write),
            'help', '-h', '--help' => self::printUsage($script, $write, 0),
            default => self::printUsage($script, $write, 1, "Unknown command: {$command}"),
        };
    }

    /**
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(int): void $onWorkerStart
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param Closure(string): void $write
     */
    private static function handleStart(
        Closure $handler,
        SupervisorConfig $config,
        PidFile $pidFile,
        ?Closure $onWorkerStart,
        ?Closure $onError,
        Closure $write,
    ): int {
        $running = $pidFile->runningPid();
        if ($running !== null) {
            $write("Server is already running (PID {$running}).");
            return 1;
        }

        if ($config->daemonize) {
            // Fork a launcher so the invoking CLI process can wait for readiness and return exit code 0
            if (!function_exists('pcntl_fork')) {
                throw new ServerError('Daemon mode requires the pcntl extension');
            }
            $child = pcntl_fork();
            if ($child === -1) {
                throw new ServerError('Failed to fork daemon launcher');
            }
            if ($child === 0) {
                $supervisor = new WorkerSupervisor($handler, $config, $onWorkerStart, $onError);
                $supervisor->run();
                exit(0);
            }

            pcntl_waitpid($child, $status);
            $deadline = microtime(true) + $config->readyTimeout;
            while (microtime(true) < $deadline) {
                $masterPid = $pidFile->runningPid();
                if ($masterPid !== null) {
                    $write("Server started in daemon mode (PID {$masterPid}) on {$config->server->bindUri()} with {$config->workers} worker(s).");
                    return 0;
                }
                usleep(20_000);
            }

            $write('Server failed to start within readyTimeout.');
            return 1;
        }

        $write("Starting server on {$config->server->bindUri()} with {$config->workers} worker(s)...");
        $supervisor = new WorkerSupervisor($handler, $config, $onWorkerStart, $onError);
        $supervisor->run();
        return 0;
    }

    /** @param Closure(string): void $write */
    private static function handleStop(PidFile $pidFile, float $timeout, Closure $write): int
    {
        $pid = $pidFile->runningPid();
        if ($pid === null) {
            $write('Server is not running.');
            return 0;
        }

        if (!function_exists('posix_kill')) {
            throw new ServerError('stop requires the posix extension');
        }

        posix_kill($pid, SIGTERM);
        $deadline = microtime(true) + $timeout;
        while (microtime(true) < $deadline) {
            if (!PidFile::isProcessAlive($pid)) {
                $write("Server (PID {$pid}) stopped.");
                return 0;
            }
            usleep(20_000);
        }

        $write("Timed out waiting for server (PID {$pid}) to stop.");
        return 1;
    }

    /** @param Closure(string): void $write */
    private static function handleReload(PidFile $pidFile, Closure $write): int
    {
        $pid = $pidFile->runningPid();
        if ($pid === null) {
            $write('Server is not running.');
            return 1;
        }

        if (!function_exists('posix_kill')) {
            throw new ServerError('reload requires the posix extension');
        }

        posix_kill($pid, SIGUSR1);
        $write("Sent rolling reload signal (SIGUSR1) to server (PID {$pid}).");
        return 0;
    }

    /**
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(int): void $onWorkerStart
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param Closure(string): void $write
     */
    private static function handleRestart(
        Closure $handler,
        SupervisorConfig $config,
        PidFile $pidFile,
        ?Closure $onWorkerStart,
        ?Closure $onError,
        Closure $write,
    ): int {
        if ($pidFile->runningPid() !== null) {
            $stopCode = self::handleStop($pidFile, $config->stopTimeout, $write);
            if ($stopCode !== 0) {
                return $stopCode;
            }
        }

        return self::handleStart($handler, $config, $pidFile, $onWorkerStart, $onError, $write);
    }

    /** @param Closure(string): void $write */
    private static function handleStatus(PidFile $pidFile, SupervisorConfig $config, Closure $write): int
    {
        $pid = $pidFile->runningPid();
        if ($pid === null) {
            $write('Server is not running.');
            return 1;
        }

        $write("Server is running (PID {$pid}) on {$config->server->bindUri()} ({$config->workers} worker(s)).");
        return 0;
    }

    /** @param Closure(string): void $write */
    private static function printUsage(string $script, Closure $write, int $code, ?string $error = null): int
    {
        if ($error !== null) {
            $write($error);
        }
        $write("Usage: php {$script} <start [-d]|stop|reload|restart [-d]|status>");
        return $code;
    }
}
