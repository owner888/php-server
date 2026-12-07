<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Process;

use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\Process\PidFile;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\Process\WorkerSupervisor;
use Owner888\Server\ServerConfig;
use PHPUnit\Framework\TestCase;

final class WorkerSupervisorTest extends TestCase
{
    private string $tempDir;

    protected function setUp(): void
    {
        if (!function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('pcntl/posix extensions required');
        }
        $this->tempDir = sys_get_temp_dir() . '/php_server_sup_test_' . uniqid('', true);
        mkdir($this->tempDir, 0777, true);
    }

    protected function tearDown(): void
    {
        foreach (glob($this->tempDir . '/*') ?: [] as $f) {
            if (is_file($f)) {
                unlink($f);
            }
        }
        if (is_dir($this->tempDir)) {
            rmdir($this->tempDir);
        }
    }

    private function pickFreePort(): int
    {
        $s = stream_socket_server('tcp://127.0.0.1:0');
        self::assertNotFalse($s);
        $name = stream_socket_get_name($s, false);
        fclose($s);
        self::assertIsString($name);
        return (int) substr($name, strrpos($name, ':') + 1);
    }

    /**
     * @return array{status: int, body: string}
     */
    private function httpGet(int $port, string $path): array
    {
        $errno = 0;
        $errstr = '';
        $sock = stream_socket_client("tcp://127.0.0.1:{$port}", $errno, $errstr, 3.0);
        self::assertNotFalse($sock, "Connect to 127.0.0.1:{$port} failed: {$errstr}");
        stream_set_timeout($sock, 5);
        fwrite($sock, "GET {$path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");

        $raw = '';
        while (!feof($sock)) {
            $chunk = fread($sock, 8192);
            if ($chunk === '' || $chunk === false) {
                break;
            }
            $raw .= $chunk;
        }
        fclose($sock);

        self::assertStringContainsString("\r\n\r\n", $raw, "Incomplete HTTP response: {$raw}");
        [$head, $body] = explode("\r\n\r\n", $raw, 2);
        preg_match('#^HTTP/1\.\d\s+(\d{3})#', $head, $m);

        return ['status' => (int) ($m[1] ?? 0), 'body' => $body];
    }

    public function testMultiWorkerServesRequestsAndAutoRespawnsCrashedWorker(): void
    {
        $port = $this->pickFreePort();
        $pidPath = $this->tempDir . '/master.pid';
        $logPath = $this->tempDir . '/master.log';

        $masterPid = pcntl_fork();
        self::assertNotSame(-1, $masterPid);

        if ($masterPid === 0) {
            $supervisor = new WorkerSupervisor(
                handler: static function (Request $req, ResponseWriter $res): void {
                    $res->json(['pid' => getmypid(), 'path' => $req->path]);
                },
                config: new SupervisorConfig(
                    server: new ServerConfig(host: '127.0.0.1', port: $port, drainTimeout: 2.0),
                    workers: 2,
                    pidFile: $pidPath,
                    logFile: $logPath,
                    restartBackoff: 0.05,
                ),
            );
            $supervisor->run();
            exit(0);
        }

        try {
            // Wait for master PID file and log confirming workers are ready
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                if (is_file($logPath) && str_contains((string) file_get_contents($logPath), 'started 2 worker(s)')) {
                    break;
                }
                usleep(20_000);
            }

            $pidFile = new PidFile($pidPath);
            self::assertSame($masterPid, $pidFile->runningPid());

            // 1. Send multiple requests and collect worker PIDs
            $seenPids = [];
            for ($i = 0; $i < 12; $i++) {
                $r = $this->httpGet($port, "/req-{$i}");
                self::assertSame(200, $r['status']);
                $data = json_decode($r['body'], true);
                self::assertSame("/req-{$i}", $data['path']);
                $seenPids[$data['pid']] = true;
            }
            self::assertNotEmpty($seenPids);

            // 2. Kill one worker with SIGKILL and verify master reaps and auto-respawns a replacement
            $victimPid = array_key_first($seenPids);
            self::assertIsInt($victimPid);
            posix_kill($victimPid, SIGKILL);

            $respawnDeadline = microtime(true) + 4.0;
            while (microtime(true) < $respawnDeadline) {
                $log = (string) file_get_contents($logPath);
                if (str_contains($log, 'Respawned worker')) {
                    break;
                }
                usleep(25_000);
            }

            self::assertStringContainsString('Respawned worker', (string) file_get_contents($logPath));

            // 3. Server remains healthy after respawn
            $after = $this->httpGet($port, '/after-crash');
            self::assertSame(200, $after['status']);
            $afterData = json_decode($after['body'], true);
            self::assertNotSame($victimPid, $afterData['pid']);
        } finally {
            posix_kill($masterPid, SIGTERM);
            pcntl_waitpid($masterPid, $status);
        }

        // PID file cleaned up on graceful shutdown
        self::assertFileDoesNotExist($pidPath);
    }

    public function testZeroDowntimeRollingReloadDrainsInFlightStreamAndDropsZeroRequests(): void
    {
        $port = $this->pickFreePort();
        $pidPath = $this->tempDir . '/reload.pid';
        $logPath = $this->tempDir . '/reload.log';

        $masterPid = pcntl_fork();
        self::assertNotSame(-1, $masterPid);

        if ($masterPid === 0) {
            $supervisor = new WorkerSupervisor(
                handler: static function (Request $req, ResponseWriter $res): void {
                    if ($req->path === '/slow-stream') {
                        $res->stream((static function (): \Generator {
                            for ($i = 1; $i <= 5; $i++) {
                                \Owner888\Async\Async::delay(0.04);
                                yield "step-{$i}|";
                            }
                        })(), 200, ['Content-Type' => 'text/plain']);
                        return;
                    }
                    $res->json(['pid' => getmypid()]);
                },
                config: new SupervisorConfig(
                    server: new ServerConfig(host: '127.0.0.1', port: $port, drainTimeout: 3.0),
                    workers: 2,
                    pidFile: $pidPath,
                    logFile: $logPath,
                ),
            );
            $supervisor->run();
            exit(0);
        }

        try {
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                if (is_file($logPath) && str_contains((string) file_get_contents($logPath), 'started 2 worker(s)')) {
                    break;
                }
                usleep(20_000);
            }

            // Record initial generation worker PIDs
            $gen1Pids = [];
            for ($i = 0; $i < 10; $i++) {
                $r = $this->httpGet($port, '/pid');
                self::assertSame(200, $r['status']);
                $gen1Pids[json_decode($r['body'], true)['pid']] = true;
            }

            // Start an in-flight slow streaming request in a child process
            $slowOut = $this->tempDir . '/slow.out';
            $slowPid = pcntl_fork();
            if ($slowPid === 0) {
                $r = $this->httpGet($port, '/slow-stream');
                file_put_contents($slowOut, json_encode($r));
                exit(0);
            }

            // Start continuous traffic during reload in another child process
            $trafficOut = $this->tempDir . '/traffic.out';
            $trafficPid = pcntl_fork();
            if ($trafficPid === 0) {
                $ok = 0;
                $fail = 0;
                for ($i = 0; $i < 40; $i++) {
                    try {
                        $r = $this->httpGet($port, '/pid');
                        if ($r['status'] === 200) {
                            $ok++;
                        } else {
                            $fail++;
                        }
                    } catch (\Throwable) {
                        $fail++;
                    }
                    usleep(5_000);
                }
                file_put_contents($trafficOut, json_encode(['ok' => $ok, 'fail' => $fail]));
                exit(0);
            }

            // Wait until slow stream is mid-flight, then trigger zero-downtime rolling reload
            usleep(60_000);
            posix_kill($masterPid, SIGUSR1);

            pcntl_waitpid($slowPid, $st1);
            pcntl_waitpid($trafficPid, $st2);

            $slowResult = json_decode((string) file_get_contents($slowOut), true);
            self::assertSame(200, $slowResult['status']);
            self::assertStringContainsString('step-1|', $slowResult['body']);
            self::assertStringContainsString('step-5|', $slowResult['body']);

            $trafficResult = json_decode((string) file_get_contents($trafficOut), true);
            self::assertSame(40, $trafficResult['ok'], 'Rolling reload must drop zero requests');
            self::assertSame(0, $trafficResult['fail']);

            // Wait for old generation workers to exit cleanly after draining
            $drainDeadline = microtime(true) + 4.0;
            while (microtime(true) < $drainDeadline) {
                $log = (string) file_get_contents($logPath);
                if (substr_count($log, 'gen 1) exited cleanly') >= 2) {
                    break;
                }
                usleep(25_000);
            }

            // Verify subsequent requests are exclusively served by new generation PIDs
            for ($i = 0; $i < 8; $i++) {
                $r = $this->httpGet($port, '/pid');
                self::assertSame(200, $r['status']);
                $pid = json_decode($r['body'], true)['pid'];
                self::assertArrayNotHasKey($pid, $gen1Pids, 'Old generation worker should have exited');
            }
        } finally {
            posix_kill($masterPid, SIGTERM);
            pcntl_waitpid($masterPid, $status);
        }
    }

    public function testSingleWorkerRollingReloadReplacesPidCleanly(): void
    {
        $port = $this->pickFreePort();
        $logPath = $this->tempDir . '/single.log';

        $masterPid = pcntl_fork();
        self::assertNotSame(-1, $masterPid);

        if ($masterPid === 0) {
            $supervisor = new WorkerSupervisor(
                handler: static fn (Request $req, ResponseWriter $res) => $res->json(['pid' => getmypid()]),
                config: new SupervisorConfig(
                    server: new ServerConfig(host: '127.0.0.1', port: $port, drainTimeout: 2.0),
                    workers: 1,
                    logFile: $logPath,
                ),
            );
            $supervisor->run();
            exit(0);
        }

        try {
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                if (is_file($logPath) && str_contains((string) file_get_contents($logPath), 'started 1 worker(s)')) {
                    break;
                }
                usleep(20_000);
            }

            $before = json_decode($this->httpGet($port, '/pid')['body'], true)['pid'];
            posix_kill($masterPid, SIGHUP);

            $reloadDeadline = microtime(true) + 4.0;
            while (microtime(true) < $reloadDeadline) {
                if (str_contains((string) file_get_contents($logPath), 'gen 1) exited cleanly')) {
                    break;
                }
                usleep(25_000);
            }

            $after = json_decode($this->httpGet($port, '/pid')['body'], true)['pid'];
            self::assertNotSame($before, $after);
        } finally {
            posix_kill($masterPid, SIGTERM);
            pcntl_waitpid($masterPid, $status);
        }
    }
}
