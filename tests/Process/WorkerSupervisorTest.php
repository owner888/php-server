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
}
