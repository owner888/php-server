<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Process;

use InvalidArgumentException;
use Owner888\Server\Process\PidFile;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\ServerConfig;
use Owner888\Server\ServerError;
use PHPUnit\Framework\TestCase;

final class SupervisorConfigAndPidFileTest extends TestCase
{
    private string $tempDir;

    protected function setUp(): void
    {
        $this->tempDir = sys_get_temp_dir() . '/php_server_pid_test_' . uniqid('', true);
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

    public function testSupervisorConfigAutoEnablesReusePortForMultipleWorkers(): void
    {
        $cfg = new SupervisorConfig(
            server: new ServerConfig(host: '127.0.0.1', port: 9527, reusePort: false, http2: true, maxConcurrentStreams: 32),
            workers: 4,
        );

        self::assertSame(4, $cfg->workers);
        self::assertTrue($cfg->server->reusePort);
        self::assertTrue($cfg->server->http2);
        self::assertSame(32, $cfg->server->maxConcurrentStreams);
        self::assertFalse($cfg->daemonize);
        self::assertTrue($cfg->withDaemonize(true)->daemonize);
    }

    public function testSupervisorConfigRejectsInvalidWorkerCount(): void
    {
        $this->expectException(InvalidArgumentException::class);
        new SupervisorConfig(workers: 0);
    }

    public function testPidFileAcquireReadReleaseAndStaleOverwrite(): void
    {
        $pidPath = $this->tempDir . '/master.pid';
        $pidFile = new PidFile($pidPath);

        self::assertNull($pidFile->read());
        self::assertNull($pidFile->runningPid());

        // Write a stale (non-existent) PID and verify acquire overwrites it cleanly
        file_put_contents($pidPath, "999999\n");
        self::assertSame(999999, $pidFile->read());
        self::assertNull($pidFile->runningPid());

        $myPid = (int) getmypid();
        $pidFile->acquire($myPid);
        self::assertSame($myPid, $pidFile->read());
        self::assertSame($myPid, $pidFile->runningPid());

        // Re-acquiring with the same PID is idempotent
        $pidFile->acquire($myPid);

        // Another PID must not steal an active PID file
        try {
            $pidFile->acquire($myPid + 1);
            self::fail('Expected ServerError when active PID already owns file');
        } catch (ServerError $e) {
            self::assertStringContainsString('already running', $e->getMessage());
        }

        // Release with wrong owner PID does nothing
        $pidFile->release($myPid + 1);
        self::assertFileExists($pidPath);

        // Release with real owner PID removes file
        $pidFile->release($myPid);
        self::assertFileDoesNotExist($pidPath);
    }
}
