<?php

declare(strict_types=1);

namespace Owner888\Server\Test\WebSocket;

use Closure;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Async\Socket;
use Owner888\Server\Connection;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use Owner888\Server\WebSocket\Frame;
use Owner888\Server\WebSocket\FrameCodec;
use Owner888\Server\WebSocket\Handshake;
use Owner888\Server\WebSocket\Opcode;
use Owner888\Server\WebSocket\WebSocketConnection;
use Owner888\Server\WebSocket\WebSocketError;
use PHPUnit\Framework\TestCase;

final class WebSocketServerTest extends TestCase
{
    protected function setUp(): void
    {
        Loop::reset();
    }

    protected function tearDown(): void
    {
        Loop::reset();
    }

    /**
     * @param Closure(Request, ResponseWriter): void $handler
     * @param Closure(int): void $clientFn
     */
    private function withServer(Closure $handler, Closure $clientFn): void
    {
        Async::run(static function () use ($handler, $clientFn): void {
            $server = new HttpServer($handler, new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0));
            $server->listen();
            $port = $server->port();
            $serveFuture = Async::spawn(static fn () => $server->serve());
            try {
                $clientFn($port);
            } finally {
                $server->stop();
                $serveFuture->await();
            }
        });
    }

    /**
     * Perform a raw TCP WebSocket client handshake and return a `Connection` for frame-level assertions.
     *
     * @return array{conn: Connection, head: string}
     */
    private function dialAndHandshake(int $port, string $path = '/ws', array $extraHeaders = []): array
    {
        $errno = 0;
        $errstr = '';
        $stream = stream_socket_client("tcp://127.0.0.1:{$port}", $errno, $errstr, 3.0);
        self::assertNotFalse($stream, "Connect failed: {$errstr}");
        $conn = new Connection($stream);

        $key = base64_encode(random_bytes(16));
        $reqLines = [
            "GET {$path} HTTP/1.1",
            'Host: 127.0.0.1',
            'Upgrade: websocket',
            'Connection: Upgrade',
            "Sec-WebSocket-Key: {$key}",
            'Sec-WebSocket-Version: 13',
        ];
        foreach ($extraHeaders as $k => $v) {
            $reqLines[] = "{$k}: {$v}";
        }
        $conn->write(implode("\r\n", $reqLines) . "\r\n\r\n");

        $head = $conn->readUntil("\r\n\r\n", 8192, 5.0);
        self::assertIsString($head);
        self::assertStringContainsString('HTTP/1.1 101 Switching Protocols', $head);
        self::assertStringContainsString('Sec-WebSocket-Accept: ' . Handshake::acceptKey($key), $head);

        return ['conn' => $conn, 'head' => $head];
    }

    public function testEchoTextBinaryLargePayloadAndSubprotocol(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $offered = Handshake::requestedSubprotocols($req);
                $chosen = in_array('json.v1', $offered, true) ? 'json.v1' : null;
                $ws = $res->upgrade($req, $chosen);

                foreach ($ws->messages() as $frame) {
                    if ($frame->isText()) {
                        $ws->sendText('echo:' . $frame->payload);
                    } else {
                        $ws->sendBinary($frame->payload);
                    }
                }
            },
            function (int $port): void {
                ['conn' => $c, 'head' => $head] = $this->dialAndHandshake($port, '/ws', [
                    'Sec-WebSocket-Protocol' => 'json.v1, fallback',
                ]);
                self::assertStringContainsString('Sec-WebSocket-Protocol: json.v1', $head);

                try {
                    // 1. Text
                    $c->write(FrameCodec::encode(Frame::text('hello fiber'), mask: true));
                    $f1 = FrameCodec::readFrame($c, 1024 * 1024, 5.0, requireMask: false);
                    self::assertNotNull($f1);
                    self::assertSame(Opcode::Text, $f1->opcode);
                    self::assertSame('echo:hello fiber', $f1->payload);

                    // 2. Large Binary (> 64KB, 64-bit length framing)
                    $big = random_bytes(80_000);
                    $c->write(FrameCodec::encode(Frame::binary($big), mask: true));
                    $f2 = FrameCodec::readFrame($c, 1024 * 1024, 5.0, requireMask: false);
                    self::assertNotNull($f2);
                    self::assertSame(Opcode::Binary, $f2->opcode);
                    self::assertSame(sha1($big), sha1($f2->payload));

                    // 3. Graceful Close handshake
                    $c->write(FrameCodec::encode(Frame::close(1000, 'bye'), mask: true));
                    $closeReply = FrameCodec::readFrame($c, 1024, 5.0, requireMask: false);
                    self::assertNotNull($closeReply);
                    self::assertSame(Opcode::Close, $closeReply->opcode);
                    self::assertSame(1000, $closeReply->closeCode());
                } finally {
                    $c->close();
                }
            },
        );
    }

    public function testFragmentedMessageWithInterleavedPingAndAutoPong(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $ws = $res->upgrade($req);
                $frame = $ws->receive(5.0);
                if ($frame !== null) {
                    $ws->sendText('reassembled:' . $frame->payload);
                }
                $ws->close(1000);
            },
            function (int $port): void {
                ['conn' => $c] = $this->dialAndHandshake($port);
                try {
                    // Fragment 1 (FIN=0, Text)
                    $c->write(FrameCodec::encode(new Frame(Opcode::Text, 'hello ', fin: false), mask: true));
                    // Interleaved Ping control frame (RFC 6455 §5.4)
                    $c->write(FrameCodec::encode(Frame::ping('hb-42'), mask: true));
                    // Fragment 2 (FIN=1, Continuation)
                    $c->write(FrameCodec::encode(new Frame(Opcode::Continuation, 'world', fin: true), mask: true));

                    // Expect Pong first, then reassembled echo
                    $pong = FrameCodec::readFrame($c, 1024, 5.0, requireMask: false);
                    self::assertNotNull($pong);
                    self::assertSame(Opcode::Pong, $pong->opcode);
                    self::assertSame('hb-42', $pong->payload);

                    $echo = FrameCodec::readFrame($c, 1024, 5.0, requireMask: false);
                    self::assertNotNull($echo);
                    self::assertSame('reassembled:hello world', $echo->payload);
                } finally {
                    $c->close();
                }
            },
        );
    }

    public function testConcurrentFiberWritesDoNotInterleaveFrames(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $ws = $res->upgrade($req);
                $f1 = Async::spawn(static function () use ($ws): void {
                    for ($i = 0; $i < 10; $i++) {
                        $ws->sendText("A-{$i}-" . str_repeat('a', 4096));
                    }
                });
                $f2 = Async::spawn(static function () use ($ws): void {
                    for ($i = 0; $i < 10; $i++) {
                        $ws->sendText("B-{$i}-" . str_repeat('b', 4096));
                    }
                });
                $f1->await();
                $f2->await();
                $ws->close(1000);
            },
            function (int $port): void {
                ['conn' => $c] = $this->dialAndHandshake($port);
                try {
                    $aCount = 0;
                    $bCount = 0;
                    for ($i = 0; $i < 20; $i++) {
                        $frame = FrameCodec::readFrame($c, 1024 * 1024, 5.0, requireMask: false);
                        self::assertNotNull($frame);
                        self::assertSame(Opcode::Text, $frame->opcode);
                        if (str_starts_with($frame->payload, 'A-')) {
                            $aCount++;
                            self::assertStringEndsWith(str_repeat('a', 4096), $frame->payload);
                        } else {
                            $bCount++;
                            self::assertStringStartsWith('B-', $frame->payload);
                            self::assertStringEndsWith(str_repeat('b', 4096), $frame->payload);
                        }
                    }
                    self::assertSame(10, $aCount);
                    self::assertSame(10, $bCount);
                } finally {
                    $c->close();
                }
            },
        );
    }

    public function testProtocolViolationsSendCloseCodeAndAbort(): void
    {
        $caughtCodes = [];

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use (&$caughtCodes): void {
                $ws = $res->upgrade($req, maxMessageBytes: 64);
                try {
                    $ws->receive(5.0);
                } catch (WebSocketError $e) {
                    $caughtCodes[] = $e->closeCode;
                }
            },
            function (int $port) use (&$caughtCodes): void {
                // 1. Invalid UTF-8 in Text frame -> 1007
                ['conn' => $c1] = $this->dialAndHandshake($port);
                $c1->write(FrameCodec::encode(Frame::text("\xFF\xFE\xFD"), mask: true));
                $close1 = FrameCodec::readFrame($c1, 1024, 5.0, requireMask: false);
                $c1->close();
                self::assertNotNull($close1);
                self::assertSame(Opcode::Close, $close1->opcode);
                self::assertSame(1007, $close1->closeCode());

                // 2. Oversized message -> 1009
                ['conn' => $c2] = $this->dialAndHandshake($port);
                $c2->write(FrameCodec::encode(Frame::binary(str_repeat('X', 128)), mask: true));
                $close2 = FrameCodec::readFrame($c2, 1024, 5.0, requireMask: false);
                $c2->close();
                self::assertNotNull($close2);
                self::assertSame(Opcode::Close, $close2->opcode);
                self::assertSame(1009, $close2->closeCode());

                // 3. Unmasked client frame -> 1002
                ['conn' => $c3] = $this->dialAndHandshake($port);
                $c3->write(FrameCodec::encode(Frame::text('bad'), mask: false));
                $close3 = FrameCodec::readFrame($c3, 1024, 5.0, requireMask: false);
                $c3->close();
                self::assertNotNull($close3);
                self::assertSame(Opcode::Close, $close3->opcode);
                self::assertSame(1002, $close3->closeCode());

                self::assertSame([1007, 1009, 1002], $caughtCodes);
            },
        );
    }

    public function testUnsupportedVersionReturns426WithVersionHeader(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $res->upgrade($req);
            },
            function (int $port): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $key = base64_encode(random_bytes(16));
                    $sock->write(
                        "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        . "Sec-WebSocket-Key: {$key}\r\nSec-WebSocket-Version: 8\r\n\r\n",
                    );
                    $resp = $sock->read(4096, 5.0);
                    self::assertIsString($resp);
                    self::assertStringStartsWith('HTTP/1.1 426 Upgrade Required', $resp);
                    self::assertStringContainsString('Sec-WebSocket-Version: 13', $resp);
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testAbruptPeerDisconnectSets1006AndAbortsSignal(): void
    {
        $serverCloseCode = null;
        $serverSignalAborted = false;

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use (&$serverCloseCode, &$serverSignalAborted): void {
                $ws = $res->upgrade($req);
                $frame = $ws->receive(5.0);
                self::assertNull($frame);
                $serverCloseCode = $ws->closeCode();
                $serverSignalAborted = $ws->signal->aborted();
            },
            function (int $port): void {
                ['conn' => $c] = $this->dialAndHandshake($port);
                $c->close();
                Async::delay(0.03);
            },
        );

        self::assertSame(1006, $serverCloseCode);
        self::assertTrue($serverSignalAborted);
    }

    public function testOnPingAndOnPongControlFrameCallbacks(): void
    {
        $seenPings = [];
        $seenPongs = [];

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use (&$seenPings, &$seenPongs): void {
                $ws = $res->upgrade($req);
                $ws->onPing(static function (string $payload) use (&$seenPings, $ws): ?bool {
                    $seenPings[] = $payload;
                    if ($payload === 'custom') {
                        $ws->pong('custom-reply');
                        return false; // suppress automatic pong
                    }
                    return null; // allow automatic pong
                });
                $ws->onPong(static function (string $payload) use (&$seenPongs): void {
                    $seenPongs[] = $payload;
                });

                // Initiate a server-side ping so client can answer with pong
                $ws->ping('srv-hb');

                foreach ($ws->messages(5.0) as $frame) {
                    $ws->sendText('ok:' . $frame->payload);
                }
            },
            function (int $port): void {
                ['conn' => $c] = $this->dialAndHandshake($port);
                try {
                    // 1. Read server-initiated ping and reply with pong
                    $srvPing = FrameCodec::readFrame($c, 4096, 5.0, requireMask: false);
                    self::assertNotNull($srvPing);
                    self::assertSame(Opcode::Ping, $srvPing->opcode);
                    self::assertSame('srv-hb', $srvPing->payload);
                    $c->write(FrameCodec::encode(Frame::pong($srvPing->payload), mask: true));

                    // 2. Client ping -> observer fires + automatic pong replies with exact payload
                    $c->write(FrameCodec::encode(Frame::ping('obs'), mask: true));
                    $pong1 = FrameCodec::readFrame($c, 4096, 5.0, requireMask: false);
                    self::assertNotNull($pong1);
                    self::assertSame(Opcode::Pong, $pong1->opcode);
                    self::assertSame('obs', $pong1->payload);

                    // 3. Client ping 'custom' -> callback returns false and sends custom pong (no duplicate auto-pong)
                    $c->write(FrameCodec::encode(Frame::ping('custom'), mask: true));
                    $pong2 = FrameCodec::readFrame($c, 4096, 5.0, requireMask: false);
                    self::assertNotNull($pong2);
                    self::assertSame(Opcode::Pong, $pong2->opcode);
                    self::assertSame('custom-reply', $pong2->payload);

                    // 4. Subsequent text frame confirms no extra pong frame was queued
                    $c->write(FrameCodec::encode(Frame::text('done'), mask: true));
                    $reply = FrameCodec::readFrame($c, 4096, 5.0, requireMask: false);
                    self::assertNotNull($reply);
                    self::assertSame(Opcode::Text, $reply->opcode);
                    self::assertSame('ok:done', $reply->payload);

                    $c->write(FrameCodec::encode(Frame::close(1000), mask: true));
                    FrameCodec::readFrame($c, 4096, 5.0, requireMask: false);
                } finally {
                    $c->close();
                }
            },
        );

        self::assertSame(['obs', 'custom'], $seenPings);
        self::assertSame(['srv-hb'], $seenPongs);
    }
}
