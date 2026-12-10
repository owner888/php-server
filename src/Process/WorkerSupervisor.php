<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

use Closure;
use InvalidArgumentException;
use Owner888\Async\AbortController;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerError;
use Owner888\Server\TcpServer;
use Throwable;

/**
 * Multi-process Master/Worker supervisor using `pcntl_fork` and `SO_REUSEPORT`.
 *
 * Supports both single-service HTTP/WebSocket deployments and multi-service topologies
 * (multiple HTTP/WS ports plus custom background workers under one Master process).
 *
 * Design invariants:
 * - The master process NEVER opens listening sockets or creates an `Io\Poll` / `Loop` instance,
 *   preventing kqueue/epoll fd corruption across `fork()`.
 * - Each worker resets `Loop`, installs native zero-polling `Loop::onSignal()` handlers,
 *   runs optional `$onWorkerStart`, binds its own `SO_REUSEPORT` socket (for HTTP/WS services),
 *   signals readiness to master over a Unix socketpair, then serves in `Async::run()`.
 * - Crashed workers are reaped immediately (no zombies) and automatically respawned with backoff.
 * - `SIGUSR2` refreshes an atomic JSON status snapshot next to the PID file for `status` inspection.
 */
final class WorkerSupervisor
{
    /** @var list<ServiceDefinition> */
    private readonly array $services;

    /**
     * @var array<int, array{
     *   pid: int,
     *   serviceKey: int,
     *   service: string,
     *   protocol: string,
     *   listen: string,
     *   index: int,
     *   generation: int,
     *   stopping: bool,
     *   stopSentAt: float,
     *   drainTimeout: float
     * }>
     */
    private array $workers = [];

    /** @var list<array{serviceKey: int, index: int, dueAt: float}> */
    private array $pendingRespawns = [];

    private int $generation = 1;

    private bool $stopping = false;

    private bool $reloadRequested = false;

    private bool $statusRequested = false;

    private int $startedAt = 0;

    private string $eventLoopName = 'stream-select';

    private ?PidFile $pidFile = null;

    private ?string $statusFile = null;

    /** @var list<resource> Retained daemon stdio handles (fd 0/1/2) so PHP never GC-closes them */
    private static array $stdioHandles = [];

    /** @var array<int, resource> Shared listening sockets for Darwin multi-worker TCP load distribution */
    private array $sharedSockets = [];

    /**
     * @param ?Closure(Request, ResponseWriter): void $handler Single-service HTTP/WS handler (omit when passing `$services`)
     * @param ?Closure(int): void $onWorkerStart Called inside each worker after fork and before listen()
     * @param ?Closure(Throwable, ?Request): void $onError
     * @param ?Closure(string): void $onLog
     * @param ?list<ServiceDefinition> $services Multi-service definitions (use `WorkerSupervisor::multi()` for clarity)
     */
    public function __construct(
        ?Closure $handler = null,
        public readonly SupervisorConfig $config = new SupervisorConfig(),
        ?Closure $onWorkerStart = null,
        ?Closure $onError = null,
        private readonly ?Closure $onLog = null,
        ?array $services = null,
        private readonly ?string $scriptName = null,
    ) {
        if ($services !== null) {
            if ($services === []) {
                throw new InvalidArgumentException('WorkerSupervisor requires at least one ServiceDefinition');
            }
            $normalized = [];
            foreach ($services as $svc) {
                if (!$svc instanceof ServiceDefinition) {
                    throw new InvalidArgumentException('Every service must be an instance of ServiceDefinition');
                }
                $normalized[] = $svc;
            }
            $this->services = $normalized;
        } elseif ($handler !== null) {
            $this->services = [
                ServiceDefinition::http(
                    name: 'http',
                    server: $this->config->server,
                    handler: $handler,
                    count: $this->config->workers,
                    protocol: 'http',
                    onWorkerStart: $onWorkerStart,
                    onError: $onError,
                ),
            ];
        } else {
            throw new InvalidArgumentException('WorkerSupervisor requires either a handler or a non-empty services list');
        }

        if ($this->config->pidFile !== null) {
            $this->pidFile = new PidFile($this->config->pidFile);
            $this->statusFile = $this->config->pidFile . '.status.json';
        }
    }

    /**
     * Create a supervisor managing multiple named service groups under one Master process.
     *
     * @param list<ServiceDefinition> $services
     * @param ?Closure(string): void $onLog
     */
    public static function multi(
        array $services,
        SupervisorConfig $config = new SupervisorConfig(),
        ?Closure $onLog = null,
        ?string $scriptName = null,
    ): self {
        return new self(
            handler: null,
            config: $config,
            onLog: $onLog,
            services: $services,
            scriptName: $scriptName,
        );
    }

    /**
     * @return list<ServiceDefinition>
     */
    public function services(): array
    {
        return $this->services;
    }

    public function statusFilePath(): ?string
    {
        return $this->statusFile;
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
        $this->startedAt = time();
        $this->eventLoopName = ProcessDisplay::detectEventLoop();

        $script = $this->scriptName ?? (is_string($GLOBALS['argv'][0] ?? null) ? $GLOBALS['argv'][0] : 'server.php');
        ProcessDisplay::setProcessTitle("php-server: master process start_file={$script}");

        try {
            $this->installMasterSignals();
            $this->prepareSharedSockets();

            foreach ($this->services as $serviceKey => $svc) {
                for ($i = 0; $i < $svc->count; $i++) {
                    $this->spawnWorker($serviceKey, $i, $this->generation);
                }
            }

            $this->writeStatusSnapshot();

            if (count($this->services) === 1) {
                $this->log(sprintf(
                    'Master PID %d started %d worker(s) on %s (gen %d)',
                    (int) getmypid(),
                    count($this->workers),
                    $this->services[0]->listenDisplay(),
                    $this->generation,
                ));
            } else {
                $this->log(sprintf(
                    'Master PID %d started %d worker(s) across %d service(s) (gen %d)',
                    (int) getmypid(),
                    count($this->workers),
                    count($this->services),
                    $this->generation,
                ));
            }

            $this->superviseLoop();
        } finally {
            $this->shutdownAllWorkers();
            $this->closeSharedSockets();
            $this->removeStatusSnapshot();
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

    /**
     * Request an immediate refresh of the `.status.json` snapshot (safe to invoke from signal handler).
     */
    public function requestStatusSnapshot(): void
    {
        $this->statusRequested = true;
    }

    private function superviseLoop(): void
    {
        while (!$this->stopping) {
            pcntl_signal_dispatch();

            if ($this->reloadRequested && !$this->stopping) {
                $this->reloadRequested = false;
                $this->performRollingReload();
            }

            $changed = $this->reapChildren();
            if ($this->processPendingRespawns()) {
                $changed = true;
            }
            $this->enforceStopDeadlines();

            if ($this->statusRequested || $changed) {
                $this->statusRequested = false;
                $this->writeStatusSnapshot();
            }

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
        foreach ($this->services as $serviceKey => $svc) {
            for ($i = 0; $i < $svc->count; $i++) {
                try {
                    $this->spawnWorker($serviceKey, $i, $nextGen);
                    $newReady++;
                } catch (Throwable $e) {
                    $this->log("Failed to spawn generation {$nextGen} worker {$svc->name} #{$i}: " . $e->getMessage());
                }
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

        $this->writeStatusSnapshot();
    }

    private function spawnWorker(int $serviceKey, int $index, int $generation): int
    {
        $svc = $this->services[$serviceKey];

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
            $sharedSocket = $this->sharedSockets[$serviceKey] ?? null;
            foreach ($this->sharedSockets as $k => $sock) {
                if ($k !== $serviceKey && is_resource($sock)) {
                    @fclose($sock);
                }
            }
            $this->sharedSockets = [];
            $this->runWorkerProcess($svc, $index, $childSock, $sharedSocket);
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
            throw new ServerError("Worker {$svc->name} #{$index} (PID {$pid}) failed to start: {$detail}");
        }

        $this->workers[$pid] = [
            'pid' => $pid,
            'serviceKey' => $serviceKey,
            'service' => $svc->name,
            'protocol' => $svc->protocol,
            'listen' => $svc->listenDisplay(),
            'index' => $index,
            'generation' => $generation,
            'stopping' => false,
            'stopSentAt' => 0.0,
            'drainTimeout' => ($svc->server ?? $this->config->server)->drainTimeout,
        ];

        return $pid;
    }

    /**
     * @param resource $readySock
     * @param resource|null $sharedSocket
     */
    private function runWorkerProcess(ServiceDefinition $svc, int $index, mixed $readySock, mixed $sharedSocket = null): void
    {
        Loop::reset();
        ProcessDisplay::setProcessTitle("php-server: worker process {$svc->name} #{$index} {$svc->listenDisplay()}");

        // Reset inherited master handlers before installing worker-native Loop signal watchers
        pcntl_signal(SIGUSR1, SIG_IGN);
        pcntl_signal(SIGUSR2, SIG_IGN);
        pcntl_signal(SIGHUP, SIG_IGN);
        if (defined('SIGPIPE')) {
            pcntl_signal(SIGPIPE, SIG_IGN);
        }

        $loop = Loop::get();
        $stopRequested = false;
        $server = null;
        $abort = new AbortController();

        $onStop = static function () use (&$stopRequested, &$server, $abort): void {
            $stopRequested = true;
            $abort->abort('Worker stopping');
            if ($server instanceof HttpServer || $server instanceof TcpServer) {
                $server->stop();
            }
        };

        // Install zero-polling self-pipe signal watchers BEFORE notifying Master of readiness
        $termId = $loop->onSignal(SIGTERM, $onStop);
        $intId = $loop->onSignal(SIGINT, $onStop);

        try {
            if ($svc->onWorkerStart !== null) {
                ($svc->onWorkerStart)($index);
            }

            if ($svc->handler !== null) {
                $server = new HttpServer($svc->handler, $svc->server ?? $this->config->server, $svc->onError, $sharedSocket);
                $server->listen();

                fwrite($readySock, 'READY:' . getmypid() . "\n");
                fclose($readySock);

                if (!$stopRequested) {
                    Async::run(static function () use ($server): void {
                        $server->serve();
                    });
                }
            } elseif ($svc->tcpHandler !== null) {
                $server = new TcpServer($svc->tcpHandler, $svc->server ?? $this->config->server, $svc->onError, $sharedSocket);
                $server->listen();

                fwrite($readySock, 'READY:' . getmypid() . "\n");
                fclose($readySock);

                if (!$stopRequested) {
                    Async::run(static function () use ($server): void {
                        $server->serve();
                    });
                }
            } elseif ($svc->runner !== null) {
                fwrite($readySock, 'READY:' . getmypid() . "\n");
                fclose($readySock);

                if (!$stopRequested) {
                    $runner = $svc->runner;
                    Async::run(static function () use ($runner, $index, $abort): void {
                        $runner($index, $abort->signal);
                    });
                }
            }
        } catch (Throwable $e) {
            if (is_resource($readySock)) {
                fwrite($readySock, 'ERROR:' . str_replace(["\r", "\n"], ' ', $e->getMessage()) . "\n");
                fclose($readySock);
            } else {
                $this->log("Worker {$svc->name} #{$index} (PID " . getmypid() . ') crashed: ' . $e->getMessage());
            }
            exit(1);
        } finally {
            $loop->cancel($termId);
            $loop->cancel($intId);
        }

        exit(0);
    }

    private function reapChildren(): bool
    {
        $reaped = false;
        while (($pid = pcntl_waitpid(-1, $status, WNOHANG)) > 0) {
            $info = $this->workers[$pid] ?? null;
            unset($this->workers[$pid]);

            if ($info === null) {
                continue;
            }
            $reaped = true;

            if ($info['stopping'] || $this->stopping || $info['generation'] !== $this->generation) {
                $this->log("Worker {$info['service']} #{$info['index']} (PID {$pid}, gen {$info['generation']}) exited cleanly");
                continue;
            }

            $exitCode = pcntl_wifexited($status) ? pcntl_wexitstatus($status) : -1;
            $signal = pcntl_wifsignaled($status) ? pcntl_wtermsig($status) : 0;
            $this->log("Worker {$info['service']} #{$info['index']} (PID {$pid}) exited unexpectedly (code={$exitCode}, signal={$signal}); scheduling respawn");

            $this->pendingRespawns[] = [
                'serviceKey' => $info['serviceKey'],
                'index' => $info['index'],
                'dueAt' => microtime(true) + $this->config->restartBackoff,
            ];
        }

        return $reaped;
    }

    private function processPendingRespawns(): bool
    {
        if ($this->stopping || $this->pendingRespawns === []) {
            return false;
        }

        $now = microtime(true);
        $remaining = [];
        $respawned = false;
        foreach ($this->pendingRespawns as $task) {
            if ($now < $task['dueAt']) {
                $remaining[] = $task;
                continue;
            }
            $svc = $this->services[$task['serviceKey']];
            try {
                $newPid = $this->spawnWorker($task['serviceKey'], $task['index'], $this->generation);
                $this->log("Respawned worker {$svc->name} #{$task['index']} as PID {$newPid} (gen {$this->generation})");
                $respawned = true;
            } catch (Throwable $e) {
                $this->log("Respawn failed for worker {$svc->name} #{$task['index']}: " . $e->getMessage());
                $remaining[] = [
                    'serviceKey' => $task['serviceKey'],
                    'index' => $task['index'],
                    'dueAt' => microtime(true) + max(0.5, $this->config->restartBackoff),
                ];
            }
        }
        $this->pendingRespawns = $remaining;

        return $respawned;
    }

    private function enforceStopDeadlines(): void
    {
        $now = microtime(true);

        foreach ($this->workers as $pid => $info) {
            $killAfter = $info['drainTimeout'] + 2.0;
            if ($info['stopping'] && $info['stopSentAt'] > 0.0 && ($now - $info['stopSentAt']) >= $killAfter) {
                $this->log("Worker {$info['service']} #{$info['index']} (PID {$pid}) exceeded drain deadline; sending SIGKILL");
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

    private function writeStatusSnapshot(): void
    {
        if ($this->statusFile === null) {
            return;
        }

        $rows = array_values($this->workers);
        usort($rows, static function (array $a, array $b): int {
            return [$a['serviceKey'], $a['index'], $a['generation'], $a['pid']]
                <=> [$b['serviceKey'], $b['index'], $b['generation'], $b['pid']];
        });

        $workers = [];
        foreach ($rows as $info) {
            $workers[] = [
                'pid' => $info['pid'],
                'service' => $info['service'],
                'index' => $info['index'],
                'generation' => $info['generation'],
                'protocol' => $info['protocol'],
                'listen' => $info['listen'],
                'state' => $info['stopping'] ? 'draining' : 'running',
            ];
        }

        $payload = [
            'master_pid' => (int) getmypid(),
            'started_at' => $this->startedAt,
            'updated_at' => microtime(true),
            'event_loop' => $this->eventLoopName,
            'generation' => $this->generation,
            'workers' => $workers,
        ];

        $json = json_encode($payload, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        if (!is_string($json)) {
            return;
        }

        $dir = dirname($this->statusFile);
        if (!is_dir($dir)) {
            mkdir($dir, 0775, true);
        }

        $tmp = $this->statusFile . '.tmp.' . getmypid();
        set_error_handler(static fn (): bool => true);
        try {
            if (file_put_contents($tmp, $json, LOCK_EX) !== false) {
                rename($tmp, $this->statusFile);
            }
        } finally {
            restore_error_handler();
        }
    }

    private function removeStatusSnapshot(): void
    {
        if ($this->statusFile !== null && is_file($this->statusFile)) {
            set_error_handler(static fn (): bool => true);
            try {
                unlink($this->statusFile);
            } finally {
                restore_error_handler();
            }
        }
    }

    private function installMasterSignals(): void
    {
        pcntl_async_signals(true);
        pcntl_signal(SIGTERM, fn () => $this->requestStop());
        pcntl_signal(SIGINT, fn () => $this->requestStop());
        pcntl_signal(SIGUSR1, fn () => $this->requestReload());
        pcntl_signal(SIGUSR2, fn () => $this->requestStatusSnapshot());
        pcntl_signal(SIGHUP, fn () => $this->requestReload());
        pcntl_signal(SIGCHLD, static function (): void {});
        if (defined('SIGPIPE')) {
            pcntl_signal(SIGPIPE, SIG_IGN);
        }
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

        // Retain all three streams in a static property so PHP does not GC-close fd 0/1/2
        // and allow accepted TCP client sockets to accidentally claim STDOUT (fd 1).
        self::$stdioHandles = [];
        foreach ([['/dev/null', 'rb'], [$logTarget, 'ab'], [$logTarget, 'ab']] as [$path, $mode]) {
            $stream = fopen($path, $mode);
            if (is_resource($stream)) {
                self::$stdioHandles[] = $stream;
            }
        }
    }

    /**
     * On Darwin (macOS), BSD SO_REUSEPORT does not load-balance TCP connections across sockets,
     * so multi-worker services share a single listening socket inherited across fork().
     * On Linux, SO_REUSEPORT balances cleanly in kernel across per-worker sockets.
     */
    private function prepareSharedSockets(): void
    {
        if (PHP_OS_FAMILY !== 'Darwin') {
            return;
        }

        foreach ($this->services as $serviceKey => $svc) {
            if ($svc->count <= 1 || ($svc->handler === null && $svc->tcpHandler === null)) {
                continue;
            }
            $serverCfg = $svc->server ?? $this->config->server;
            $context = stream_context_create([
                'socket' => [
                    'backlog' => $serverCfg->backlog,
                    'so_reuseaddr' => true,
                ],
            ]);
            $errno = 0;
            $errstr = '';
            $socket = @stream_socket_server(
                $serverCfg->bindUri(),
                $errno,
                $errstr,
                STREAM_SERVER_BIND | STREAM_SERVER_LISTEN,
                $context,
            );
            if ($socket === false) {
                $this->closeSharedSockets();
                throw new ServerError("Failed to bind shared socket on {$serverCfg->bindUri()}: {$errstr}");
            }
            stream_set_blocking($socket, false);
            $this->sharedSockets[$serviceKey] = $socket;
        }
    }

    private function closeSharedSockets(): void
    {
        foreach ($this->sharedSockets as $sock) {
            if (is_resource($sock)) {
                @fclose($sock);
            }
        }
        $this->sharedSockets = [];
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
