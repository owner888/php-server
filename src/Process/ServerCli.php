<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use InvalidArgumentException;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerError;
use Throwable;

/**
 * Production CLI runner supporting `start [-d]`, `stop`, `reload`, `restart [-d]`, and `status`,
 * with Workerman-grade startup banners and live `SIGUSR2` process status tables.
 */
final class ServerCli
{
    /**
     * Execute a CLI command for a single HTTP/WebSocket service and return a POSIX exit code.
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
        string $serviceName = 'http',
    ): int {
        $service = ServiceDefinition::http(
            name: $serviceName,
            server: $config->server,
            handler: $handler,
            count: $config->workers,
            protocol: 'http',
            onWorkerStart: $onWorkerStart,
            onError: $onError,
        );

        return self::runMulti($argv, [$service], $config, $onOutput);
    }

    /**
     * Execute a CLI command for one or more named service groups managed by a single Master process.
     *
     * @param list<string> $argv
     * @param list<ServiceDefinition> $services
     * @param ?Closure(string): void $onOutput Custom output sink (defaults to STDOUT)
     */
    public static function runMulti(
        array $argv,
        array $services,
        SupervisorConfig $config = new SupervisorConfig(),
        ?Closure $onOutput = null,
    ): int {
        if ($services === []) {
            throw new InvalidArgumentException('ServerCli::runMulti() requires at least one ServiceDefinition');
        }
        $normalizedServices = [];
        foreach ($services as $svc) {
            if (!$svc instanceof ServiceDefinition) {
                throw new InvalidArgumentException('Every service must be an instance of ServiceDefinition');
            }
            $normalizedServices[] = $svc;
        }

        $script = $argv[0] ?? 'server.php';
        $command = strtolower((string) ($argv[1] ?? 'help'));
        $flags = array_slice($argv, 2);
        $daemon = in_array('-d', $flags, true) || in_array('--daemon', $flags, true);

        $write = $onOutput ?? static function (string $line): void {
            fwrite(STDOUT, $line . "\n");
        };

        $defaultPort = $normalizedServices[0]->server?->port ?? $config->server->port;
        $pidPath = $config->pidFile ?? (sys_get_temp_dir() . '/php-server-' . $defaultPort . '.pid');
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
        $statusPath = $pidPath . '.status.json';

        return match ($command) {
            'start' => self::handleStart($script, $normalizedServices, $effectiveConfig, $pidFile, $statusPath, $write),
            'stop' => self::handleStop($pidFile, $effectiveConfig->stopTimeout, $write),
            'reload' => self::handleReload($pidFile, $write),
            'restart' => self::handleRestart($script, $normalizedServices, $effectiveConfig, $pidFile, $statusPath, $write),
            'status' => self::handleStatus($pidFile, $statusPath, $normalizedServices, $write),
            'help', '-h', '--help' => self::printUsage($script, $write, 0),
            default => self::printUsage($script, $write, 1, "Unknown command: {$command}"),
        };
    }

    /**
     * @param list<ServiceDefinition> $services
     * @param Closure(string): void $write
     */
    private static function handleStart(
        string $script,
        array $services,
        SupervisorConfig $config,
        PidFile $pidFile,
        string $statusPath,
        Closure $write,
    ): int {
        $running = $pidFile->runningPid();
        if ($running !== null) {
            $write("Server is already running (PID {$running}).");
            return 1;
        }

        if ($config->daemonize) {
            // Fork a launcher so the invoking CLI process can wait for full worker readiness and return exit code 0
            if (!function_exists('pcntl_fork')) {
                throw new ServerError('Daemon mode requires the pcntl extension');
            }
            $child = pcntl_fork();
            if ($child === -1) {
                throw new ServerError('Failed to fork daemon launcher');
            }
            if ($child === 0) {
                $supervisor = WorkerSupervisor::multi($services, $config, scriptName: $script);
                $supervisor->run();
                exit(0);
            }

            pcntl_waitpid($child, $status);
            $deadline = microtime(true) + $config->readyTimeout;
            while (microtime(true) < $deadline) {
                $masterPid = $pidFile->runningPid();
                if ($masterPid !== null && is_file($statusPath)) {
                    $write(ProcessDisplay::formatStartupBanner($script, true, $services));
                    return 0;
                }
                usleep(20_000);
            }

            $write('Server failed to start within readyTimeout.');
            return 1;
        }

        $write(ProcessDisplay::formatStartupBanner($script, false, $services));
        $supervisor = WorkerSupervisor::multi($services, $config, scriptName: $script);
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
     * @param list<ServiceDefinition> $services
     * @param Closure(string): void $write
     */
    private static function handleRestart(
        string $script,
        array $services,
        SupervisorConfig $config,
        PidFile $pidFile,
        string $statusPath,
        Closure $write,
    ): int {
        if ($pidFile->runningPid() !== null) {
            $stopCode = self::handleStop($pidFile, $config->stopTimeout, $write);
            if ($stopCode !== 0) {
                return $stopCode;
            }
        }

        return self::handleStart($script, $services, $config, $pidFile, $statusPath, $write);
    }

    /**
     * @param list<ServiceDefinition> $services
     * @param Closure(string): void $write
     */
    private static function handleStatus(
        PidFile $pidFile,
        string $statusPath,
        array $services,
        Closure $write,
    ): int {
        $pid = $pidFile->runningPid();
        if ($pid === null) {
            $write('Server is not running.');
            return 1;
        }

        $beforeUpdated = self::readSnapshotTimestamp($statusPath);

        if (function_exists('posix_kill')) {
            posix_kill($pid, SIGUSR2);
            $deadline = microtime(true) + 0.5;
            while (microtime(true) < $deadline) {
                $currentUpdated = self::readSnapshotTimestamp($statusPath);
                if ($currentUpdated !== null && ($beforeUpdated === null || $currentUpdated > $beforeUpdated)) {
                    break;
                }
                usleep(15_000);
            }
        }

        $snapshot = self::readStatusSnapshot($statusPath);
        if ($snapshot !== null) {
            $write(ProcessDisplay::formatStatusTable($snapshot));
            return 0;
        }

        $totalWorkers = 0;
        foreach ($services as $svc) {
            $totalWorkers += $svc->count;
        }
        $write("Server is running (PID {$pid}) with {$totalWorkers} configured worker(s) across " . count($services) . ' service(s).');
        return 0;
    }

    private static function readSnapshotTimestamp(string $statusPath): ?float
    {
        $snapshot = self::readStatusSnapshot($statusPath);
        if ($snapshot === null || !isset($snapshot['updated_at'])) {
            return null;
        }

        return (float) $snapshot['updated_at'];
    }

    /**
     * @return ?array{
     *   master_pid: int,
     *   started_at: int,
     *   updated_at?: float,
     *   event_loop: string,
     *   generation: int,
     *   workers: list<array{pid: int, service: string, index: int, generation: int, protocol: string, listen: string, state: string}>
     * }
     */
    private static function readStatusSnapshot(string $statusPath): ?array
    {
        if (!is_file($statusPath)) {
            return null;
        }

        set_error_handler(static fn (): bool => true);
        try {
            $raw = file_get_contents($statusPath);
        } finally {
            restore_error_handler();
        }

        if (!is_string($raw) || $raw === '') {
            return null;
        }

        $data = json_decode($raw, true);
        if (
            !is_array($data)
            || !isset($data['master_pid'], $data['started_at'], $data['event_loop'], $data['generation'], $data['workers'])
            || !is_array($data['workers'])
        ) {
            return null;
        }

        /** @var array{master_pid: int, started_at: int, updated_at?: float, event_loop: string, generation: int, workers: list<array{pid: int, service: string, index: int, generation: int, protocol: string, listen: string, state: string}>} $data */
        return $data;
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
