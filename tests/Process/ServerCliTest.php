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
            // 1. start -d prints Workerman-style startup banner once workers are ready
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' start -d');
            self::assertSame(0, $code, "start -d failed: {$out}");
            self::assertStringContainsString('start in DAEMON mode', $out);
            self::assertStringContainsString('PHP-SERVER', $out);
            self::assertStringContainsString('WORKERS', $out);
            self::assertStringContainsString("http://127.0.0.1:{$port}", $out);
            self::assertStringContainsString('[OK]', $out);
            self::assertStringContainsString('Start success.', $out);

            // 2. status triggers SIGUSR2 and prints live GLOBAL STATUS / PROCESS STATUS table
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' status');
            self::assertSame(0, $code);
            self::assertStringContainsString('GLOBAL STATUS', $out);
            self::assertStringContainsString('PROCESS STATUS', $out);
            self::assertStringContainsString('Active Workers: 2', $out);
            self::assertStringContainsString("http://127.0.0.1:{$port}", $out);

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

            // 6. stop cleans up both PID and status snapshot
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' stop');
            self::assertSame(0, $code);
            self::assertStringContainsString('stopped', $out);
            self::assertFileDoesNotExist($pidPath);
            self::assertFileDoesNotExist($pidPath . '.status.json');

            // 7. status after stop -> exit 1
            [$code] = $exec('php ' . escapeshellarg($script) . ' status');
            self::assertSame(1, $code);
        } finally {
            $exec('php ' . escapeshellarg($script) . ' stop');
        }
    }

    public function testMultiServiceCliBannerStatusAndReload(): void
    {
        $httpPort = $this->pickFreePort();
        $wsPort = $this->pickFreePort();
        $pidPath = $this->tempDir . '/multi_cli.pid';
        $logPath = $this->tempDir . '/multi_cli.log';
        $script = $this->tempDir . '/multi_cli_entry.php';
        $autoload = realpath(__DIR__ . '/../../vendor/autoload.php');

        $phpCode = <<<PHP
<?php
declare(strict_types=1);
require {$this->export($autoload)};

use Owner888\\Async\\AbortSignal;
use Owner888\\Async\\Async;
use Owner888\\Server\\Http\\Request;
use Owner888\\Server\\Http\\ResponseWriter;
use Owner888\\Server\\Process\\ServerCli;
use Owner888\\Server\\Process\\ServiceDefinition;
use Owner888\\Server\\Process\\SupervisorConfig;
use Owner888\\Server\\ServerConfig;

\$services = [
    ServiceDefinition::http(
        name: 'AI-HTTP-Server',
        server: new ServerConfig(host: '127.0.0.1', port: {$httpPort}, drainTimeout: 2.0),
        handler: static fn (Request \$req, ResponseWriter \$res) => \$res->json(['svc' => 'http', 'pid' => getmypid()]),
        count: 2,
        protocol: 'http',
    ),
    ServiceDefinition::http(
        name: 'IM-Chat-WS',
        server: new ServerConfig(host: '127.0.0.1', port: {$wsPort}, drainTimeout: 2.0),
        handler: static fn (Request \$req, ResponseWriter \$res) => \$res->json(['svc' => 'ws', 'pid' => getmypid()]),
        count: 1,
        protocol: 'ws',
    ),
    ServiceDefinition::worker(
        name: 'Queue-Worker',
        runner: static function (int \$idx, AbortSignal \$signal): void {
            while (!\$signal->aborted()) {
                Async::delay(0.03);
            }
        },
        count: 1,
        protocol: 'worker',
    ),
];

\$config = new SupervisorConfig(
    pidFile: {$this->export($pidPath)},
    logFile: {$this->export($logPath)},
);

exit(ServerCli::runMulti(\$argv, \$services, \$config));
PHP;
        file_put_contents($script, $phpCode);

        $exec = static function (string $cmd): array {
            $output = [];
            $code = 0;
            exec($cmd . ' 2>&1', $output, $code);
            return [$code, implode("\n", $output)];
        };

        try {
            // 1. start -d displays all 3 services in the startup banner
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' start -d');
            self::assertSame(0, $code, "multi start -d failed: {$out}");
            self::assertStringContainsString('AI-HTTP-Server', $out);
            self::assertStringContainsString('IM-Chat-WS', $out);
            self::assertStringContainsString('Queue-Worker', $out);
            self::assertStringContainsString("http://127.0.0.1:{$httpPort}", $out);
            self::assertStringContainsString("ws://127.0.0.1:{$wsPort}", $out);
            self::assertStringContainsString('Start success.', $out);

            // 2. status prints live table with 4 workers at Generation 1
            [$code, $statusOut] = $exec('php ' . escapeshellarg($script) . ' status');
            self::assertSame(0, $code);
            self::assertStringContainsString('Active Workers: 4', $statusOut);
            self::assertStringContainsString('Generation: 1', $statusOut);
            self::assertStringContainsString('AI-HTTP-Server', $statusOut);
            self::assertStringContainsString('IM-Chat-WS', $statusOut);
            self::assertStringContainsString('Queue-Worker', $statusOut);

            // 3. Both listening ports respond
            $s = stream_socket_client("tcp://127.0.0.1:{$httpPort}", $errno, $errstr, 3.0);
            self::assertNotFalse($s);
            fwrite($s, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            self::assertStringContainsString('"svc":"http"', (string) stream_get_contents($s));
            fclose($s);

            $s2 = stream_socket_client("tcp://127.0.0.1:{$wsPort}", $errno, $errstr, 3.0);
            self::assertNotFalse($s2);
            fwrite($s2, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            self::assertStringContainsString('"svc":"ws"', (string) stream_get_contents($s2));
            fclose($s2);

            // 4. reload -> status reflects Generation: 2
            [$code] = $exec('php ' . escapeshellarg($script) . ' reload');
            self::assertSame(0, $code);

            $deadline = microtime(true) + 4.0;
            $statusAfter = '';
            while (microtime(true) < $deadline) {
                [$c, $statusAfter] = $exec('php ' . escapeshellarg($script) . ' status');
                if ($c === 0 && str_contains($statusAfter, 'Generation: 2') && str_contains($statusAfter, 'Active Workers: 4')) {
                    break;
                }
                usleep(30_000);
            }
            self::assertStringContainsString('Generation: 2', $statusAfter);
            self::assertStringContainsString('Active Workers: 4', $statusAfter);

            // 5. stop
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' stop');
            self::assertSame(0, $code);
            self::assertStringContainsString('stopped', $out);
            self::assertFileDoesNotExist($pidPath);
            self::assertFileDoesNotExist($pidPath . '.status.json');
        } finally {
            $exec('php ' . escapeshellarg($script) . ' stop');
        }
    }

    public function testDaemonModeRetainsStdioDescriptorsWhenHandlerEchoes(): void
    {
        $port = $this->pickFreePort();
        $pidPath = $this->tempDir . '/stdio.pid';
        $logPath = $this->tempDir . '/stdio.log';
        $script = $this->tempDir . '/stdio_entry.php';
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
    static function (Request \$req, ResponseWriter \$res): void {
        \$res->json(['ok' => true, 'path' => \$req->path]);
        echo "[HTTP] ACCESS_LOG_MARKER {\$req->path}\\n";
    },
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
            [$code, $out] = $exec('php ' . escapeshellarg($script) . ' start -d');
            self::assertSame(0, $code, "start -d failed: {$out}");

            // Send 10 sequential requests over a single Keep-Alive connection; if fd 1 were closed
            // and reused by the client TCP socket, echo output would corrupt the HTTP stream.
            $s = stream_socket_client("tcp://127.0.0.1:{$port}", $errno, $errstr, 3.0);
            self::assertNotFalse($s);
            stream_set_timeout($s, 3);
            for ($i = 1; $i <= 10; $i++) {
                $conn = $i === 10 ? 'close' : 'keep-alive';
                fwrite($s, "GET /r{$i} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: {$conn}\r\n\r\n");

                $head = '';
                while (!str_contains($head, "\r\n\r\n")) {
                    $line = fgets($s, 4096);
                    self::assertNotFalse($line, "EOF while reading headers for request #{$i}");
                    $head .= $line;
                }
                self::assertStringStartsWith('HTTP/1.1 200 OK', $head, "Corrupted HTTP response on #{$i}: {$head}");
                self::assertStringNotContainsString('ACCESS_LOG_MARKER', $head);
                self::assertSame(1, preg_match('/Content-Length:\s*(\d+)/i', $head, $m));
                $len = (int) $m[1];
                $body = '';
                while (strlen($body) < $len) {
                    $chunk = fread($s, $len - strlen($body));
                    self::assertNotFalse($chunk);
                    self::assertNotSame('', $chunk);
                    $body .= $chunk;
                }
                $decoded = json_decode($body, true);
                self::assertSame(['ok' => true, 'path' => "/r{$i}"], $decoded);
            }
            fclose($s);

            // Echo output must have landed in the daemon log file, not the TCP socket
            self::assertStringContainsString('ACCESS_LOG_MARKER /r10', (string) file_get_contents($logPath));
        } finally {
            $exec('php ' . escapeshellarg($script) . ' stop');
        }
    }

    private function export(mixed $value): string
    {
        return var_export($value, true);
    }
}
