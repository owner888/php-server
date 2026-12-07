<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerError;
use Throwable;

/**
 * Multi-process Master/Worker supervisor using `pcntl_fork` and `SO_REUSEPORT`.
 *
 * Design invariants:
 * - The master process NEVER opens the listening socket or creates an `Io\Poll` / `Loop` instance,
 *   preventing kqueue/epoll fd corruption across `fork()`.
 * - Each worker resets `Loop`, runs optional `$onWorkerStart`, binds its own `SO_REUSEPORT` socket,
 *   signals readiness to master over a Unix socketpair, then serves in `Async::run()`.
 * - Crashed workers are reaped immediately (no zombies) and automatically respawned with backoff.
 */
final class WorkerSupervisor
{
    /** @var array<int, array{pid: int, index: int, generation: int, stopping: bool, stopSentAt: float}> */
    private array $workers = [];

    /** @var list<array{index: int, dueAt: float}> */
    private array $pendingRespawns = [];

    private int $generation = 1;

    private bool $stopping = false;

    private bool $reloadRequested = false;

    private ?PidFile $pidFile = null;

    /**
     * @param Closure(Request, ResponseWriter): void $handler
     * @param ?Closure(int): void $onWorkerStart Called inside each worker after fork and before listen()
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param ?Closure(string): void $onLog
     */
    public function __construct(
        private readonly Closure $handler,
        public readonly SupervisorConfig $config = new SupervisorConfig(),
        private readonly ?Closure $onWorkerStart = null,
        private readonly ?Closure $onError = null,
        private readonly ?Closure $onLog = null,
    ) {
        if ($this->config->pidFile !== null) {
            $this->pidFile = new PidFile($this->config->pidFile);
        }
    }

    /**
     * Run the master supervisor loop until stopped by `SIGTERM`/`SIGINT`.
     */
    public function run(): void
    {
        $this->assertPosixExtensions();

        if ($this->config->daemonize) {
            $this->daemonizeProcess();
        }

        $this->pidFile?->acquire();

        try {
            $this->installMasterSignals();

            for ($i = 0; $i < $this->config->workers; $i++) {
                $this->spawnWorker($i, $this->generation);
            }

            $this->log(sprintf(
                'Master PID %d started %d worker(s) on %s (gen %d)',
                (int) getmypid(),
                count($this->workers),
                $this->config->server->bindUri(),
                $this->generation,
            ));

            $this->superviseLoop();
        } finally {
            $this->shutdownAllWorkers();
            $this->pidFile?->release();
        }
    }

    /**
     * Request a graceful shutdown (safe to invoke from signal handler).
     */
    public function requestStop(): void
    {
        $this->stopping = true;
    }

    /**
     * Request a zero-downtime rolling reload (safe to invoke from signal handler).
     */
    public function requestReload(): void
    {
        if (!$this->stopping) {
            $this->reloadRequested = true;
        }
    }

    private function superviseLoop(): void
    {
        while (!$this->stopping) {
            pcntl_signal_dispatch();

            if ($this->reloadRequested && !$this->stopping) {
                $this->reloadRequested = false;
                $this->performRollingReload();
            }

            $this->reapChildren();
            $this->processPendingRespawns();
            $this->enforceStopDeadlines();

            if ($this->stopping) {
                break;
            }

            usleep(20_000);
        }
    }

    private function performRollingReload(): void
    {
        $oldPids = [];
        foreach ($this->workers as $pid => $info) {
            if (!$info['stopping']) {
                $oldPids[] = $pid;
            }
        }

        $nextGen = ++$this->generation;
        $this->log("Rolling reload initiated -> generation {$nextGen} (replacing " . count($oldPids) . ' worker(s))');

        $newReady = 0;
        for ($i = 0; $i < $this->config->workers; $i++) {
            try {
                $this->spawnWorker($i, $nextGen);
                $newReady++;
            } catch (Throwable $e) {
                $this->log("Failed to spawn generation {$nextGen} worker #{$i}: " . $e->getMessage());
            }
        }

        if ($newReady === 0) {
            $this->log("Rolling reload aborted: no generation {$nextGen} workers became ready; keeping old generation alive");
            return;
        }

        $now = microtime(true);
        foreach ($oldPids as $oldPid) {
            if (isset($this->workers[$oldPid])) {
                $this->workers[$oldPid]['stopping'] = true;
                $this->workers[$oldPid]['stopSentAt'] = $now;
                posix_kill($oldPid, SIGTERM);
            }
        }
    }

    private function spawnWorker(int $index, int $generation): int
    {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        if ($pair === false) {
            throw new ServerError('Failed to create worker readiness socketpair');
        }
        [$parentSock, $childSock] = $pair;

        $pid = pcntl_fork();
        if ($pid === -1) {
            fclose($parentSock);
            fclose($childSock);
            throw new ServerError('pcntl_fork() failed');
        }

        if ($pid === 0) {
            fclose($parentSock);
            $this->runWorkerProcess($index, $childSock);
            exit(0);
        }

        fclose($childSock);
        stream_set_blocking($parentSock, true);
        stream_set_timeout(
            $parentSock,
            (int) floor($this->config->readyTimeout),
            (int) (($this->config->readyTimeout - floor($this->config->readyTimeout)) * 1_000_000),
        );

        $line = fgets($parentSock, 1024);
        fclose($parentSock);

        if (!is_string($line) || !str_starts_with($line, 'READY:')) {
            $detail = is_string($line) ? trim($line) : 'timed out waiting for readiness';
            posix_kill($pid, SIGKILL);
            pcntl_waitpid($pid, $status);
            throw new ServerError("Worker #{$index} (PID {$pid}) failed to start: {$detail}");
        }

        $this->workers[$pid] = [
            'pid' => $pid,
            'index' => $index,
            'generation' => $generation,
            'stopping' => false,
            'stopSentAt' => 0.0,
        ];

        return $pid;
    }

    /** @param resource $readySock */
    private function runWorkerProcess(int $index, mixed $readySock): void
    {
        Loop::reset();
        pcntl_async_signals(true);

        // Reset inherited master handlers before setting worker handlers
        pcntl_signal(SIGUSR1, SIG_IGN);
        pcntl_signal(SIGHUP, SIG_IGN);

        $stopFlag = false;
        $server = null;

        $handleStop = static function () use (&$stopFlag, &$server): void {
            $stopFlag = true;
            if ($server instanceof HttpServer) {
                $server->stop();
            }
        };
        pcntl_signal(SIGTERM, $handleStop);
        pcntl_signal(SIGINT, $handleStop);

        try {
            if ($this->onWorkerStart !== null) {
                ($this->onWorkerStart)($index);
            }

            $server = new HttpServer($this->handler, $this->config->server, $this->onError);
            $server->listen();

            fwrite($readySock, 'READY:' . getmypid() . "\n");
            fclose($readySock);

            Async::run(static function () use ($server, &$stopFlag): void {
                // Lightweight signal-stop watchdog in case a signal landed before serve() entered accept
                $watchdog = Async::spawn(static function () use ($server, &$stopFlag): void {
                    while (!$stopFlag) {
                        Async::delay(0.05);
                    }
                    $server->stop();
                });

                try {
                    $server->serve();
                } finally {
                    $stopFlag = true;
                    $watchdog->await();
                }
            });
        } catch (Throwable $e) {
            if (is_resource($readySock)) {
                fwrite($readySock, 'ERROR:' . str_replace(["\r", "\n"], ' ', $e->getMessage()) . "\n");
                fclose($readySock);
            }
            exit(1);
        }

        exit(0);
    }

    private function reapChildren(): void
    {
        while (($pid = pcntl_waitpid(-1, $status, WNOHANG)) > 0) {
            $info = $this->workers[$pid] ?? null;
            unset($this->workers[$pid]);

            if ($info === null) {
                continue;
            }

            if ($info['stopping'] || $this->stopping || $info['generation'] !== $this->generation) {
                $this->log("Worker #{$info['index']} (PID {$pid}, gen {$info['generation']}) exited cleanly");
                continue;
            }

            $exitCode = pcntl_wifexited($status) ? pcntl_wexitstatus($status) : -1;
            $signal = pcntl_wifsignaled($status) ? pcntl_wtermsig($status) : 0;
            $this->log("Worker #{$info['index']} (PID {$pid}) exited unexpectedly (code={$exitCode}, signal={$signal}); scheduling respawn");

            $this->pendingRespawns[] = [
                'index' => $info['index'],
                'dueAt' => microtime(true) + $this->config->restartBackoff,
            ];
        }
    }

    private function processPendingRespawns(): void
    {
        if ($this->stopping || $this->pendingRespawns === []) {
            return;
        }

        $now = microtime(true);
        $remaining = [];
        foreach ($this->pendingRespawns as $task) {
            if ($now < $task['dueAt']) {
                $remaining[] = $task;
                continue;
            }
            try {
                $newPid = $this->spawnWorker($task['index'], $this->generation);
                $this->log("Respawned worker #{$task['index']} as PID {$newPid} (gen {$this->generation})");
            } catch (Throwable $e) {
                $this->log("Respawn failed for worker #{$task['index']}: " . $e->getMessage());
                $remaining[] = [
                    'index' => $task['index'],
                    'dueAt' => microtime(true) + max(0.5, $this->config->restartBackoff),
                ];
            }
        }
        $this->pendingRespawns = $remaining;
    }

    private function enforceStopDeadlines(): void
    {
        $now = microtime(true);
        $killAfter = $this->config->server->drainTimeout + 2.0;

        foreach ($this->workers as $pid => $info) {
            if ($info['stopping'] && $info['stopSentAt'] > 0.0 && ($now - $info['stopSentAt']) >= $killAfter) {
                $this->log("Worker #{$info['index']} (PID {$pid}) exceeded drain deadline; sending SIGKILL");
                posix_kill($pid, SIGKILL);
            }
        }
    }

    private function shutdownAllWorkers(): void
    {
        if ($this->workers === []) {
            return;
        }

        foreach ($this->workers as $pid => $info) {
            $this->workers[$pid]['stopping'] = true;
            posix_kill($pid, SIGTERM);
        }

        $deadline = microtime(true) + $this->config->stopTimeout;
        while ($this->workers !== [] && microtime(true) < $deadline) {
            $this->reapChildren();
            if ($this->workers !== []) {
                usleep(20_000);
            }
        }

        foreach ($this->workers as $pid => $_) {
            posix_kill($pid, SIGKILL);
        }
        while ($this->workers !== []) {
            $this->reapChildren();
            if ($this->workers !== []) {
                usleep(10_000);
            }
        }
    }

    private function installMasterSignals(): void
    {
        pcntl_async_signals(true);
        pcntl_signal(SIGTERM, fn () => $this->requestStop());
        pcntl_signal(SIGINT, fn () => $this->requestStop());
        pcntl_signal(SIGUSR1, fn () => $this->requestReload());
        pcntl_signal(SIGHUP, fn () => $this->requestReload());
        pcntl_signal(SIGCHLD, static function (): void {});
    }

    private function daemonizeProcess(): void
    {
        umask(0);
        $pid = pcntl_fork();
        if ($pid === -1) {
            throw new ServerError('Failed to fork daemon process');
        }
        if ($pid > 0) {
            exit(0);
        }
        if (posix_setsid() === -1) {
            throw new ServerError('posix_setsid() failed');
        }
        $pid2 = pcntl_fork();
        if ($pid2 === -1) {
            throw new ServerError('Second daemon fork failed');
        }
        if ($pid2 > 0) {
            exit(0);
        }

        $logTarget = $this->config->logFile ?? '/dev/null';
        $logDir = dirname($logTarget);
        if ($logTarget !== '/dev/null' && !is_dir($logDir)) {
            mkdir($logDir, 0775, true);
        }

        if (defined('STDIN') && is_resource(STDIN)) {
            fclose(STDIN);
        }
        if (defined('STDOUT') && is_resource(STDOUT)) {
            fclose(STDOUT);
        }
        if (defined('STDERR') && is_resource(STDERR)) {
            fclose(STDERR);
        }

        fopen('/dev/null', 'rb');
        fopen($logTarget, 'ab');
        fopen($logTarget, 'ab');
    }

    private function assertPosixExtensions(): void
    {
        if (!function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            throw new ServerError('WorkerSupervisor requires the pcntl and posix PHP extensions');
        }
    }

    private function log(string $message): void
    {
        if ($this->onLog !== null) {
            ($this->onLog)($message);
            return;
        }
        if ($this->config->logFile !== null) {
            $line = sprintf("[%s] [Supervisor] %s\n", date('Y-m-d H:i:s'), $message);
            file_put_contents($this->config->logFile, $line, FILE_APPEND | LOCK_EX);
        }
    }
}
