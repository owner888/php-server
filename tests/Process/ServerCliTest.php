<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Process;

use Owner888\Server\Process\ServerCli;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\ServerConfig;
use PHPUnit\Framework\TestCase;

final class ServerCliTest extends TestCase
{
    private string $tempDir;

    protected function setUp(): void
    {
        if (!function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('pcntl/posix extensions required');
        }
        $this->tempDir = sys_get_temp_dir() . '/php_server_cli_test_' . uniqid('', true);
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

    public function testHelpAndUnknownCommandExitCodes(): void
    {
        $out = [];
        $cfg = new SupervisorConfig(pidFile: $this->tempDir . '/unused.pid');
        $handler = static fn () => null;

        $helpCode = ServerCli::run(['server.php', 'help'], $handler, $cfg, onOutput: static function (string $line) use (&$out): void {
            $out[] = $line;
        });
        self::assertSame(0, $helpCode);
        self::assertStringContainsString('Usage: php server.php', implode("\n", $out));

        $badCode = ServerCli::run(['server.php', 'bogus'], $handler, $cfg, onOutput: static fn () => null);
        self::assertSame(1, $badCode);

        $statusCode = ServerCli::run(['server.php', 'status'], $handler, $cfg, onOutput: static fn () => null);
        self::assertSame(1, $statusCode);
    }

    public function testDaemonLifecycleStartStatusReloadStop(): void
    {
        $port = $this->pickFreePort();
        $pidPath = $this->tempDir . '/cli.pid';
        $logPath = $this->tempDir . '/cli.log';
        $script = $this->tempDir . '/cli_entry.php';
        $autoload = realpath(__DIR__ . '/../../vendor/autoload.php');

        $phpCode = <<<PHP
<?php
declare(strict_types=1);
require {$this->export($autoload)};

use Owner888\\Server\\Http\\Request;
use Owner888\\Server\\Http\\ResponseWriter;
use Owner888\\Server\\Process\\ServerCli;
use Owner888\\Server\\Process\\SupervisorConfig;
use Owner888\\Server\\ServerConfig;

\$config = new SupervisorConfig(
    server: new ServerConfig(host: '127.0.0.1', port: {$port}, drainTimeout: 2.0),
    workers: 2,
    pidFile: {$this->export($pidPath)},
    logFile: {$this->export($logPath)},
);

exit(ServerCli::run(
    \$argv,
    static fn (Request \$req, ResponseWriter \$res) => \$res->json(['pid' => getmypid()]),
    \$config,
));
PHP;
        file_put_contents($script, $phpCode);

        $exec = static function (string $cmd): array {
            $output = [];
            $code = 0;
            exec($cmd . ' 2>&1', $output, $code);
            return [$code, implode("\n", $output)];
        };

        try {
            // 1. start -d
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' start -d');
            self::assertSame(0, $code, "start -d failed: {$out}");
            self::assertStringContainsString('started in daemon mode', $out);

            // Wait briefly for workers log readiness
            $deadline = microtime(true) + 4.0;
            while (microtime(true) < $deadline) {
                if (is_file($logPath) && str_contains((string) file_get_contents($logPath), 'started 2 worker(s)')) {
                    break;
                }
                usleep(20_000);
            }

            // 2. status
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' status');
            self::assertSame(0, $code);
            self::assertStringContainsString('Server is running', $out);

            // 3. Duplicate start must fail cleanly
            [$dupCode, $dupOut] = $exec('php ' . escapeshellarg($script) . ' start -d');
            self::assertSame(1, $dupCode);
            self::assertStringContainsString('already running', $dupOut);

            // 4. Real HTTP request
            $s = stream_socket_client("tcp://127.0.0.1:{$port}", $errno, $errstr, 3.0);
            self::assertNotFalse($s);
            fwrite($s, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            $raw = stream_get_contents($s);
            fclose($s);
            self::assertStringContainsString('200 OK', (string) $raw);

            // 5. reload
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' reload');
            self::assertSame(0, $code);
            self::assertStringContainsString('SIGUSR1', $out);

            $reloadDeadline = microtime(true) + 4.0;
            while (microtime(true) < $reloadDeadline) {
                if (str_contains((string) file_get_contents($logPath), 'gen 1) exited cleanly')) {
                    break;
                }
                usleep(25_000);
            }
            self::assertStringContainsString('gen 1) exited cleanly', (string) file_get_contents($logPath));

            // 6. stop
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' stop');
            self::assertSame(0, $code);
            self::assertStringContainsString('stopped', $out);

            // 7. status after stop -> exit 1
            [$code] = $exec('php ' . escapeshellarg($script) . ' status');
            self::assertSame(1, $code);
        } finally {
            $exec('php ' . escapeshellarg($script) . ' stop');
        }
    }

    private function export(mixed $value): string
    {
        return var_export($value, true);
    }
}
