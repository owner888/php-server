<?php

declare(strict_types=1);

namespace Owner888\Server\Test;

use Owner888\Async\AbortSignal;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Async\Socket;
use Owner888\Server\Connection;
use Owner888\Server\Process\ServiceDefinition;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\Process\WorkerSupervisor;
use Owner888\Server\ServerConfig;
use Owner888\Server\TcpServer;
use PHPUnit\Framework\TestCase;

final class TcpServerTest extends TestCase
{
    protected function setUp(): void
    {
        Loop::reset();
    }

    protected function tearDown(): void
    {
        Loop::reset();
    }

    public function testConcurrentBinaryEchoAndGracefulStopSignal(): void
    {
        $stopObserved = false;

        Async::run(static function () use (&$stopObserved): void {
            $server = new TcpServer(
                handler: static function (Connection $conn, AbortSignal $serverStop) use (&$stopObserved): void {
                    while ($conn->isOpen() && !$serverStop->aborted()) {
                        $line = $conn->readUntil("\n", 4096, 5.0, $serverStop);
                        if ($line === null) {
                            break;
                        }
                        if ($line === 'HOLD') {
                            $conn->write("HELD\n", 5.0);
                            // Wait for server stop signal to abort read() immediately via AbortError
                            try {
                                $conn->read(64, 5.0, $serverStop);
                            } finally {
                                if ($serverStop->aborted()) {
                                    $stopObserved = true;
                                }
                            }
                            break;
                        }
                        $conn->write("ECHO:{$line}\n", 5.0);
                    }
                },
                config: new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0),
            );

            $server->listen();
            $port = $server->port();
            self::assertGreaterThan(0, $port);
            $serveFuture = Async::spawn(static fn () => $server->serve());

            try {
                // 1. Two concurrent clients exchange messages
                $f1 = Async::spawn(static function () use ($port): string {
                    $s = Socket::connect('127.0.0.1', $port);
                    try {
                        $s->write("alpha\n");
                        return (string) $s->read(1024, 5.0);
                    } finally {
                        $s->close();
                    }
                });
                $f2 = Async::spawn(static function () use ($port): string {
                    $s = Socket::connect('127.0.0.1', $port);
                    try {
                        $s->write("beta\n");
                        return (string) $s->read(1024, 5.0);
                    } finally {
                        $s->close();
                    }
                });

                self::assertSame("ECHO:alpha\n", $f1->await());
                self::assertSame("ECHO:beta\n", $f2->await());

                // 2. Long-lived client holding connection receives clean abort when server stops
                $holder = Socket::connect('127.0.0.1', $port);
                $holder->write("HOLD\n");
                self::assertSame("HELD\n", $holder->read(1024, 5.0));

                $server->stop();
                $serveFuture->await();
                $holder->close();
            } finally {
                $server->stop();
            }
        });

        self::assertTrue($stopObserved);
    }

    public function testMaxConnectionsRejectsExcessClients(): void
    {
        Async::run(static function (): void {
            $server = new TcpServer(
                handler: static function (Connection $conn, AbortSignal $stop): void {
                    $conn->write("OK\n", 5.0);
                    $conn->read(16, 5.0, $stop);
                },
                config: new ServerConfig(host: '127.0.0.1', port: 0, maxConnections: 1, drainTimeout: 1.0),
            );

            $server->listen();
            $port = $server->port();
            $serveFuture = Async::spawn(static fn () => $server->serve());

            try {
                $first = Socket::connect('127.0.0.1', $port);
                self::assertSame("OK\n", $first->read(16, 5.0));
                self::assertSame(1, $server->activeConnections());

                // Second connection exceeds maxConnections=1 and is closed immediately
                $second = Socket::connect('127.0.0.1', $port);
                $chunk = $second->read(16, 2.0);
                self::assertTrue($chunk === null || $chunk === '');
                $second->close();

                $first->close();
            } finally {
                $server->stop();
                $serveFuture->await();
            }
        });
    }

    public function testServiceDefinitionTcpUnderWorkerSupervisor(): void
    {
        if (!function_exists('pcntl_fork') || !function_exists('posix_kill')) {
            self::markTestSkipped('pcntl/posix extensions required');
        }

        $probe = stream_socket_server('tcp://127.0.0.1:0');
        self::assertNotFalse($probe);
        $name = stream_socket_get_name($probe, false);
        fclose($probe);
        self::assertIsString($name);
        $port = (int) substr($name, strrpos($name, ':') + 1);

        $dir = sys_get_temp_dir() . '/php_server_tcp_sup_' . uniqid('', true);
        mkdir($dir, 0777, true);
        $pidPath = $dir . '/tcp.pid';
        $statusPath = $pidPath . '.status.json';

        $masterPid = pcntl_fork();
        self::assertNotSame(-1, $masterPid);

        if ($masterPid === 0) {
            $svc = ServiceDefinition::tcp(
                name: 'MQTT-Broker',
                server: new ServerConfig(host: '127.0.0.1', port: $port, drainTimeout: 1.0),
                handler: static function (Connection $conn, AbortSignal $stop): void {
                    $line = $conn->readUntil("\n", 1024, 5.0, $stop);
                    if ($line !== null) {
                        $conn->write("MQTT-ACK:{$line}\n", 5.0);
                    }
                },
                count: 1,
                protocol: 'mqtt',
            );

            $sup = WorkerSupervisor::multi([$svc], new SupervisorConfig(pidFile: $pidPath));
            $sup->run();
            exit(0);
        }

        try {
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                if (is_file($statusPath)) {
                    break;
                }
                usleep(20_000);
            }
            self::assertFileExists($statusPath);

            $snap = json_decode((string) file_get_contents($statusPath), true);
            self::assertSame('MQTT-Broker', $snap['workers'][0]['service']);
            self::assertSame('mqtt', $snap['workers'][0]['protocol']);
            self::assertSame("mqtt://127.0.0.1:{$port}", $snap['workers'][0]['listen']);

            $client = stream_socket_client("tcp://127.0.0.1:{$port}", $errno, $errstr, 3.0);
            self::assertNotFalse($client);
            fwrite($client, "CONNECT\n");
            $reply = fgets($client, 1024);
            fclose($client);
            self::assertSame("MQTT-ACK:CONNECT\n", $reply);
        } finally {
            posix_kill($masterPid, SIGTERM);
            pcntl_waitpid($masterPid, $status);
            foreach (glob($dir . '/*') ?: [] as $f) {
                if (is_file($f)) {
                    unlink($f);
                }
            }
            if (is_dir($dir)) {
                rmdir($dir);
            }
        }
    }
}
