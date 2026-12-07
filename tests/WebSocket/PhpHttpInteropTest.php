<?php

declare(strict_types=1);

namespace Owner888\Server\Test\WebSocket;

use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Http\WebSocket as PhpHttpWebSocket;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use Owner888\Server\WebSocket\Frame;
use Owner888\Server\WebSocket\Opcode;
use PHPUnit\Framework\TestCase;

/**
 * Real loopback interoperability tests between `owner888/php-server` and `owner888/php-http` WebSocket client.
 */
final class PhpHttpInteropTest extends TestCase
{
    protected function setUp(): void
    {
        Loop::reset();
    }

    protected function tearDown(): void
    {
        Loop::reset();
    }

    public function testFullInteropWithPhpHttpWebSocketClient(): void
    {
        $pongReceived = null;
        $headerSeen = null;

        Async::run(static function () use (&$pongReceived, &$headerSeen): void {
            $server = new HttpServer(
                static function (Request $req, ResponseWriter $res) use (&$pongReceived, &$headerSeen): void {
                    $headerSeen = $req->header('X-Interop-Client');
                    $ws = $res->upgrade($req);
                    $ws->onPong(static function (string $payload) use (&$pongReceived): void {
                        $pongReceived = $payload;
                    });

                    // 1. Receive normal text and echo back
                    $m1 = $ws->receive(5.0);
                    self::assertNotNull($m1);
                    $ws->sendText('ack:' . $m1->payload);

                    // 2. Receive large (>64KB) text message and echo back
                    $m2 = $ws->receive(5.0);
                    self::assertNotNull($m2);
                    $ws->sendText($m2->payload);

                    // 3. Send a server Ping + fragmented message (client must answer Ping with Pong and reassemble)
                    $ws->ping('srv-ping-1');
                    $ws->sendFrame(new Frame(Opcode::Text, 'frag-part-1+', fin: false));
                    $ws->sendFrame(new Frame(Opcode::Continuation, 'frag-part-2', fin: true));

                    // Wait for client's next message (processing client's Pong along the way)
                    $m3 = $ws->receive(5.0);
                    self::assertNotNull($m3);
                    self::assertSame('got-fragments', $m3->payload);

                    // 4. Server-initiated graceful close with code & reason
                    $ws->close(1000, 'interop-ok');
                },
                new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0),
            );
            $server->listen();
            $port = $server->port();
            $serveFuture = Async::spawn(static fn () => $server->serve());

            try {
                $client = PhpHttpWebSocket::connect(
                    "ws://127.0.0.1:{$port}/ws",
                    ['X-Interop-Client' => 'owner888/php-http'],
                    timeout: 5.0,
                );

                try {
                    // 1. Small text echo
                    $client->send('hello-interop');
                    self::assertSame('ack:hello-interop', $client->receive(timeout: 5.0));

                    // 2. Large (>64KB) text echo
                    $large = str_repeat('你好WebSocket!', 6000); // > 72 KB UTF-8
                    $client->send($large);
                    self::assertSame($large, $client->receive(timeout: 5.0));

                    // 3. Receive fragmented message (auto-answers server Ping along the way)
                    self::assertSame('frag-part-1+frag-part-2', $client->receive(timeout: 5.0));
                    $client->send('got-fragments');

                    // 4. Receive server graceful Close
                    self::assertNull($client->receive(timeout: 5.0));
                    self::assertSame(1000, $client->closeCode());
                    self::assertSame('interop-ok', $client->closeReason());
                } finally {
                    $client->close();
                }
            } finally {
                $server->stop();
                $serveFuture->await();
            }
        });

        self::assertSame('owner888/php-http', $headerSeen);
        self::assertSame('srv-ping-1', $pongReceived);
    }

    public function testClientInitiatedGracefulCloseWithPhpHttpClient(): void
    {
        $serverCode = null;
        $serverReason = null;

        Async::run(static function () use (&$serverCode, &$serverReason): void {
            $server = new HttpServer(
                static function (Request $req, ResponseWriter $res) use (&$serverCode, &$serverReason): void {
                    $ws = $res->upgrade($req);
                    self::assertNull($ws->receive(5.0));
                    $serverCode = $ws->closeCode();
                    $serverReason = $ws->closeReason();
                },
                new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0),
            );
            $server->listen();
            $port = $server->port();
            $serveFuture = Async::spawn(static fn () => $server->serve());

            try {
                $client = PhpHttpWebSocket::connect("ws://127.0.0.1:{$port}/ws", [], timeout: 5.0);
                $client->close(1000, 'client-bye');
            } finally {
                $server->stop();
                $serveFuture->await();
            }
        });

        self::assertSame(1000, $serverCode);
        self::assertSame('client-bye', $serverReason);
    }
}
