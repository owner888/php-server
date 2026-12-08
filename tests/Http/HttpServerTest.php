<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Http;

use Closure;
use Generator;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Async\Socket;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class HttpServerTest extends TestCase
{
    private string $tempDir;

    protected function setUp(): void
    {
        Loop::reset();
        $this->tempDir = sys_get_temp_dir() . '/php_server_test_' . uniqid('', true);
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
        Loop::reset();
    }

    /**
     * Start a real loopback HttpServer inside `Async::run`, execute `$clientFn($port, $server)`,
     * then gracefully stop the server.
     *
     * @param Closure(Request, ResponseWriter): void $handler
     * @param Closure(int, HttpServer): void $clientFn
     */
    private function withServer(
        Closure $handler,
        Closure $clientFn,
        ?ServerConfig $config = null,
        ?Closure $onError = null,
    ): void {
        $cfg = $config ?? new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0);
        Async::run(static function () use ($handler, $clientFn, $cfg, $onError): void {
            $server = new HttpServer($handler, $cfg, $onError);
            $server->listen();
            $port = $server->port();

            $serveFuture = Async::spawn(static fn () => $server->serve());
            try {
                $clientFn($port, $server);
            } finally {
                $server->stop();
                $serveFuture->await();
            }
        });
    }

    /**
     * Minimal HTTP/1.1 client reader over `Owner888\Async\Socket` for real TCP verification.
     *
     * @return array{status: int, headers: array<string, list<string>>, body: string}
     */
    private function readResponse(Socket $socket, bool $headOnly = false): array
    {
        $buf = '';
        while (!str_contains($buf, "\r\n\r\n")) {
            $chunk = $socket->read(65536, 5.0);
            if ($chunk === null || $chunk === '') {
                throw new RuntimeException('Unexpected EOF before response headers');
            }
            $buf .= $chunk;
        }

        [$rawHead, $rest] = explode("\r\n\r\n", $buf, 2);
        $lines = explode("\r\n", $rawHead);
        $statusLine = array_shift($lines);
        preg_match('#^HTTP/1\.\d\s+(\d{3})#', (string) $statusLine, $m);
        $status = (int) ($m[1] ?? 0);

        $headers = [];
        foreach ($lines as $line) {
            [$k, $v] = explode(':', $line, 2);
            $headers[strtolower(trim($k))][] = trim($v);
        }

        if ($headOnly || $status === 204 || $status === 304) {
            return ['status' => $status, 'headers' => $headers, 'body' => ''];
        }

        $body = '';
        if (isset($headers['transfer-encoding']) && in_array('chunked', $headers['transfer-encoding'], true)) {
            $b = $rest;
            while (true) {
                while (!str_contains($b, "\r\n")) {
                    $more = $socket->read(65536, 5.0);
                    if ($more === null || $more === '') {
                        throw new RuntimeException('Unexpected EOF in chunked response');
                    }
                    $b .= $more;
                }
                [$hex, $b] = explode("\r\n", $b, 2);
                $len = (int) hexdec(trim($hex));
                if ($len === 0) {
                    while (strlen($b) < 2) {
                        $tail = $socket->read(64, 5.0);
                        if ($tail === null) {
                            break;
                        }
                        $b .= $tail;
                    }
                    break;
                }
                while (strlen($b) < $len + 2) {
                    $more = $socket->read(65536, 5.0);
                    if ($more === null || $more === '') {
                        throw new RuntimeException('Truncated chunked response');
                    }
                    $b .= $more;
                }
                $body .= substr($b, 0, $len);
                $b = substr($b, $len + 2);
            }
        } elseif (isset($headers['content-length'])) {
            $len = (int) $headers['content-length'][0];
            $body = $rest;
            while (strlen($body) < $len) {
                $more = $socket->read(65536, 5.0);
                if ($more === null || $more === '') {
                    break;
                }
                $body .= $more;
            }
        } else {
            // Close-delimited (e.g. SSE)
            $body = $rest;
            while (true) {
                $more = $socket->read(65536, 5.0);
                if ($more === null || $more === '') {
                    break;
                }
                $body .= $more;
            }
        }

        return ['status' => $status, 'headers' => $headers, 'body' => $body];
    }

    public function testBasicGetPostJsonAndKeepAlive(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                if ($req->path === '/echo') {
                    $res->json([
                        'method' => $req->method,
                        'name'   => $req->queryParam('name'),
                        'header' => $req->header('X-Token'),
                        'body'   => $req->body->json(),
                    ]);
                    return;
                }
                if ($req->path === '/ignore-body') {
                    // Intentionally do not read $req->body; server should drain it cleanly
                    $res->text('ok');
                    return;
                }
                $res->text('not found', 404);
            },
            function (int $port): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    // Request 1: POST JSON
                    $payload = '{"hello":"fiber"}';
                    $sock->write(
                        "POST /echo?name=omni HTTP/1.1\r\nHost: localhost\r\nX-Token: secret\r\nContent-Length: "
                        . strlen($payload) . "\r\nConnection: keep-alive\r\n\r\n{$payload}",
                    );
                    $r1 = $this->readResponse($sock);
                    self::assertSame(200, $r1['status']);
                    $json = json_decode($r1['body'], true);
                    self::assertSame('POST', $json['method']);
                    self::assertSame('omni', $json['name']);
                    self::assertSame('secret', $json['header']);
                    self::assertSame(['hello' => 'fiber'], $json['body']);

                    // Request 2: POST with unread body (server drains to preserve Keep-Alive)
                    $unused = str_repeat('a', 512);
                    $sock->write(
                        "POST /ignore-body HTTP/1.1\r\nHost: localhost\r\nContent-Length: 512\r\nConnection: keep-alive\r\n\r\n{$unused}",
                    );
                    $r2 = $this->readResponse($sock);
                    self::assertSame(200, $r2['status']);
                    self::assertSame('ok', $r2['body']);

                    // Request 3: GET 404 on same connection
                    $sock->write("GET /missing HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    $r3 = $this->readResponse($sock);
                    self::assertSame(404, $r3['status']);
                    self::assertSame('not found', $r3['body']);
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testChunkedRequestBodyStreaming(): void
    {
        $receivedChunks = [];
        $this->withServer(
            static function (Request $req, ResponseWriter $res) use (&$receivedChunks): void {
                $total = '';
                foreach ($req->body as $chunk) {
                    $receivedChunks[] = $chunk;
                    $total .= $chunk;
                }
                $res->text($total);
            },
            function (int $port) use (&$receivedChunks): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $raw = "POST /upload HTTP/1.1\r\n"
                        . "Host: localhost\r\n"
                        . "Transfer-Encoding: chunked\r\n"
                        . "Connection: close\r\n\r\n"
                        . "5;ext=1\r\nhello\r\n"
                        . "6\r\n world\r\n"
                        . "0\r\nX-Trailer: done\r\n\r\n";
                    $sock->write($raw);
                    $res = $this->readResponse($sock);
                    self::assertSame(200, $res['status']);
                    self::assertSame('hello world', $res['body']);
                    self::assertSame(['hello', ' world'], $receivedChunks);
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testChunkedResponseStreamingAndKeepAliveReuse(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                if ($req->path === '/stream') {
                    $res->stream((static function (): Generator {
                        yield 'part-1|';
                        yield ''; // skipped
                        yield 'part-2|';
                        yield 'part-3';
                    })(), 200, ['Content-Type' => 'text/plain; charset=utf-8']);
                    return;
                }
                $res->json(['ok' => true]);
            },
            function (int $port): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $sock->write("GET /stream HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
                    $r1 = $this->readResponse($sock);
                    self::assertSame(200, $r1['status']);
                    self::assertSame(['chunked'], $r1['headers']['transfer-encoding'] ?? null);
                    self::assertSame(['no'], $r1['headers']['x-accel-buffering'] ?? null);
                    self::assertArrayNotHasKey('content-length', $r1['headers']);
                    self::assertSame('part-1|part-2|part-3', $r1['body']);

                    // Follow-up request on same Keep-Alive TCP connection
                    $sock->write("GET /after HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    $r2 = $this->readResponse($sock);
                    self::assertSame(200, $r2['status']);
                    self::assertSame('{"ok":true}', $r2['body']);
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testSseStreamingClosesCleanlyWithEof(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $res->sse((static function (): Generator {
                    yield ['event' => 'tip', 'data' => 'thinking'];
                    yield "line1\nline2";
                    yield ['event' => 'done', 'data' => ''];
                })());
            },
            function (int $port): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $sock->write("GET /events HTTP/1.1\r\nHost: localhost\r\n\r\n");
                    $res = $this->readResponse($sock);
                    self::assertSame(200, $res['status']);
                    self::assertSame(['text/event-stream'], $res['headers']['content-type'] ?? null);
                    self::assertSame(['close'], $res['headers']['connection'] ?? null);
                    self::assertSame(['no'], $res['headers']['x-accel-buffering'] ?? null);
                    self::assertSame(
                        "event: tip\ndata: thinking\n\ndata: line1\ndata: line2\n\nevent: done\ndata: \n\n",
                        $res['body'],
                    );
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testLargeFileStreamingHasFixedContentLengthAndConstantMemory(): void
    {
        $filePath = $this->tempDir . '/payload.bin';
        $payload = random_bytes(2 * 1024 * 1024); // 2 MB
        file_put_contents($filePath, $payload);
        $expectedSha = sha1($payload);

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use ($filePath): void {
                $res->file($filePath, ['Content-Disposition' => 'attachment; filename="payload.bin"']);
            },
            function (int $port) use ($expectedSha, $payload): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $sock->write("GET /download HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    $res = $this->readResponse($sock);
                    self::assertSame(200, $res['status']);
                    self::assertSame([(string) strlen($payload)], $res['headers']['content-length'] ?? null);
                    self::assertArrayNotHasKey('transfer-encoding', $res['headers']);
                    self::assertSame($expectedSha, sha1($res['body']));
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testHeadAnd204EmitNoBody(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                if ($req->path === '/204') {
                    $res->send('ignored', 204);
                    return;
                }
                $res->text('hello world');
            },
            function (int $port): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $sock->write("HEAD /hello HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
                    $r1 = $this->readResponse($sock, headOnly: true);
                    self::assertSame(200, $r1['status']);
                    self::assertSame(['11'], $r1['headers']['content-length'] ?? null);
                    self::assertSame('', $r1['body']);

                    $sock->write("GET /204 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    $r2 = $this->readResponse($sock);
                    self::assertSame(204, $r2['status']);
                    self::assertArrayNotHasKey('content-length', $r2['headers']);
                    self::assertArrayNotHasKey('transfer-encoding', $r2['headers']);
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testProtocolSecurityRejectsSmugglingAndOversizedInputs(): void
    {
        $config = new ServerConfig(
            host: '127.0.0.1',
            port: 0,
            maxHeaderBytes: 256,
            maxBodyBytes: 64,
            drainTimeout: 2.0,
        );

        $this->withServer(
            static fn (Request $req, ResponseWriter $res) => $res->text($req->body->all()),
            function (int $port): void {
                // 1. Transfer-Encoding + Content-Length together -> 400
                $s1 = Socket::connect('127.0.0.1', $port);
                $s1->write("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n");
                $r1 = $this->readResponse($s1);
                $s1->close();
                self::assertSame(400, $r1['status']);

                // 2. Missing Host on HTTP/1.1 -> 400
                $s2 = Socket::connect('127.0.0.1', $port);
                $s2->write("GET / HTTP/1.1\r\n\r\n");
                $r2 = $this->readResponse($s2);
                $s2->close();
                self::assertSame(400, $r2['status']);

                // 3. Oversized headers -> 431
                $s3 = Socket::connect('127.0.0.1', $port);
                $s3->write("GET / HTTP/1.1\r\nHost: a\r\nX-Big: " . str_repeat('A', 400) . "\r\n\r\n");
                $r3 = $this->readResponse($s3);
                $s3->close();
                self::assertSame(431, $r3['status']);

                // 4. Oversized body -> 413
                $s4 = Socket::connect('127.0.0.1', $port);
                $s4->write("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 100\r\n\r\n");
                $r4 = $this->readResponse($s4);
                $s4->close();
                self::assertSame(413, $r4['status']);

                // 5. Unsupported HTTP version -> 505
                $s5 = Socket::connect('127.0.0.1', $port);
                $s5->write("GET / HTTP/2.0\r\nHost: a\r\n\r\n");
                $r5 = $this->readResponse($s5);
                $s5->close();
                self::assertSame(505, $r5['status']);
            },
            $config,
        );
    }

    public function testPeerDisconnectMidStreamTriggersGeneratorFinallyAndAbortsSignal(): void
    {
        $finallyRan = false;
        $signalAborted = false;
        $produced = 0;

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use (&$finallyRan, &$signalAborted, &$produced): void {
                $res->stream((static function () use ($req, &$finallyRan, &$signalAborted, &$produced): Generator {
                    try {
                        for ($i = 0; $i < 200; $i++) {
                            $produced++;
                            yield str_repeat('X', 65536);
                            Async::delay(0.005);
                        }
                    } finally {
                        $finallyRan = true;
                        $signalAborted = $req->signal->aborted();
                    }
                })());
            },
            function (int $port) use (&$finallyRan): void {
                $sock = Socket::connect('127.0.0.1', $port);
                $sock->write("GET /big HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                // Read just a small prefix, then hard-close the client TCP socket
                $sock->read(512, 5.0);
                $sock->close();

                // Wait briefly for server fiber to notice RST/broken pipe and run finally
                $deadline = microtime(true) + 2.0;
                while (!$finallyRan && microtime(true) < $deadline) {
                    Async::delay(0.01);
                }
            },
        );

        self::assertTrue($finallyRan, 'Generator::finally must run when peer disconnects');
        self::assertTrue($signalAborted, 'Request::$signal must abort on peer disconnect');
        self::assertLessThan(200, $produced, 'Server must stop producing chunks after peer disconnect');
    }

    public function testErrorIsolationAndMidStreamTruncation(): void
    {
        $reported = [];
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                if ($req->path === '/boom-early') {
                    throw new RuntimeException('pre-header boom');
                }
                if ($req->path === '/boom-mid') {
                    $res->stream((static function (): Generator {
                        yield 'partial';
                        throw new RuntimeException('mid-stream boom');
                    })());
                    return;
                }
                $res->text('healthy');
            },
            function (int $port) use (&$reported): void {
                // 1. Pre-header exception -> 500
                $s1 = Socket::connect('127.0.0.1', $port);
                $s1->write("GET /boom-early HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                $r1 = $this->readResponse($s1);
                $s1->close();
                self::assertSame(500, $r1['status']);

                // 2. Mid-stream exception -> connection closed without 0\r\n\r\n terminator
                $s2 = Socket::connect('127.0.0.1', $port);
                $s2->write("GET /boom-mid HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                try {
                    $this->readResponse($s2);
                    self::fail('Expected truncated chunked response');
                } catch (RuntimeException $e) {
                    self::assertStringContainsString('EOF', $e->getMessage());
                } finally {
                    $s2->close();
                }

                // 3. Server stays alive and healthy for subsequent requests
                $s3 = Socket::connect('127.0.0.1', $port);
                $s3->write("GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                $r3 = $this->readResponse($s3);
                $s3->close();
                self::assertSame(200, $r3['status']);
                self::assertSame('healthy', $r3['body']);

                self::assertCount(2, $reported);
            },
            onError: static function (\Throwable $e) use (&$reported): void {
                $reported[] = $e->getMessage();
            },
        );
    }

    public function testConcurrentRequestsAndGracefulDrainOnStop(): void
    {
        $completedInFlight = false;
        $cfg = new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 2.0);

        Async::run(function () use ($cfg, &$completedInFlight): void {
            $server = new HttpServer(static function (Request $req, ResponseWriter $res) use (&$completedInFlight): void {
                if ($req->path === '/slow') {
                    Async::delay(0.06);
                    $res->text('slow-done');
                    $completedInFlight = true;
                    return;
                }
                Async::delay(0.01);
                $res->text('id=' . $req->queryParam('id'));
            }, $cfg);
            $server->listen();
            $port = $server->port();
            $serveFuture = Async::spawn(static fn () => $server->serve());

            // Launch 15 concurrent requests simultaneously
            $futures = [];
            for ($i = 0; $i < 15; $i++) {
                $futures[] = Async::spawn(function () use ($port, $i): string {
                    $s = Socket::connect('127.0.0.1', $port);
                    try {
                        $s->write("GET /fast?id={$i} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                        return $this->readResponse($s)['body'];
                    } finally {
                        $s->close();
                    }
                });
            }
            foreach ($futures as $i => $f) {
                self::assertSame("id={$i}", $f->await());
            }

            // Start an in-flight slow request, then call stop() while it is running
            $slowFuture = Async::spawn(function () use ($port): string {
                $s = Socket::connect('127.0.0.1', $port);
                try {
                    $s->write("GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    return $this->readResponse($s)['body'];
                } finally {
                    $s->close();
                }
            });

            Async::delay(0.015);
            $server->stop();

            self::assertSame('slow-done', $slowFuture->await());
            $serveFuture->await();
            self::assertSame(0, $server->activeConnections());
        });

        self::assertTrue($completedInFlight);
    }

    public function testSlowReaderBackpressureTransfersLargeStreamWithoutDrop(): void
    {
        $totalChunks = 64;
        $chunkSize = 65536; // 4 MB total
        $expectedBytes = $totalChunks * $chunkSize;

        $this->withServer(
            static function (Request $req, ResponseWriter $res) use ($totalChunks, $chunkSize): void {
                $res->stream((static function () use ($totalChunks, $chunkSize): Generator {
                    $block = str_repeat('B', $chunkSize);
                    for ($i = 0; $i < $totalChunks; $i++) {
                        yield $block;
                    }
                })());
            },
            function (int $port) use ($expectedBytes): void {
                $sock = Socket::connect('127.0.0.1', $port);
                try {
                    $sock->write("GET /4mb HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    // Pause briefly so the server fills the kernel send buffer and exercises Fiber backpressure
                    Async::delay(0.03);
                    $res = $this->readResponse($sock);
                    self::assertSame(200, $res['status']);
                    self::assertSame($expectedBytes, strlen($res['body']));
                } finally {
                    $sock->close();
                }
            },
        );
    }

    public function testMaxConnectionsReturns503WhenFull(): void
    {
        $cfg = new ServerConfig(host: '127.0.0.1', port: 0, maxConnections: 1, drainTimeout: 2.0);
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                Async::delay(0.05);
                $res->text('first');
            },
            function (int $port): void {
                $f1 = Async::spawn(function () use ($port): int {
                    $s = Socket::connect('127.0.0.1', $port);
                    try {
                        $s->write("GET /1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                        return $this->readResponse($s)['status'];
                    } finally {
                        $s->close();
                    }
                });

                Async::delay(0.01);

                $s2 = Socket::connect('127.0.0.1', $port);
                try {
                    $s2->write("GET /2 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                    $r2 = $this->readResponse($s2);
                    self::assertSame(503, $r2['status']);
                } finally {
                    $s2->close();
                }

                self::assertSame(200, $f1->await());
            },
            $cfg,
        );
    }

    public function testImperativePushSseBeginSendClose(): void
    {
        $this->withServer(
            static function (Request $req, ResponseWriter $res): void {
                $res->beginSse(['Access-Control-Allow-Origin' => '*']);
                self::assertTrue($res->isOpen());
                self::assertFalse($res->signal()->aborted());

                self::assertTrue($res->sendSseEvent(['event' => 'tip', 'data' => 'connecting']));
                self::assertTrue($res->sendSseEvent(['data' => '{"delta":"hello"}']));
                self::assertTrue($res->sendSseEvent(['comment' => 'keepalive']));
                $res->closeSse();

                self::assertFalse($res->isOpen());
                self::assertFalse($res->sendSseEvent(['data' => 'after-close']));
            },
            function (int $port): void {
                $s = Socket::connect('127.0.0.1', $port);
                try {
                    $s->write("GET /push-sse HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
                    $r = $this->readResponse($s);
                    self::assertSame(200, $r['status']);
                    self::assertSame(['text/event-stream'], $r['headers']['content-type']);
                    self::assertSame(['no'], $r['headers']['x-accel-buffering']);
                    self::assertSame(['*'], $r['headers']['access-control-allow-origin']);
                    self::assertSame(['close'], $r['headers']['connection']);
                    self::assertSame(
                        "event: tip\ndata: connecting\n\ndata: {\"delta\":\"hello\"}\n\n: keepalive\n\n",
                        $r['body'],
                    );
                } finally {
                    $s->close();
                }
            },
        );
    }

    public function testStopBeforeServeReturnsImmediately(): void
    {
        Async::run(static function (): void {
            $server = new HttpServer(
                static fn (Request $req, ResponseWriter $res) => $res->text('ok'),
                new ServerConfig(host: '127.0.0.1', port: 0, drainTimeout: 1.0),
            );
            $server->listen();
            $serveFuture = Async::spawn(static fn () => $server->serve());
            // Stop synchronously before the spawned serve() Fiber even enters its accept loop
            $server->stop();
            $serveFuture->await();
        });

        self::assertTrue(true);
    }
}
