<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Http;

use Closure;
use Fiber;
use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Async\Socket;
use Owner888\Http\Http2\HpackDecoder;
use Owner888\Http\Http2\HpackEncoder;
use Owner888\Server\Http\Http2\Frame;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\Process\ServiceDefinition;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\ServerConfig;
use Owner888\Server\TlsConfig;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class Http2ServerTest extends TestCase
{
    protected function setUp(): void
    {
        Loop::reset();
    }

    protected function tearDown(): void
    {
        Loop::reset();
    }

    private function withServer(Closure $handler, Closure $client, ?TlsConfig $tls = null, int $poolSize = 16): void
    {
        Async::run(static function () use ($handler, $client, $tls, $poolSize): void {
            $server = new HttpServer($handler, new ServerConfig(port: 0, idleTimeout: 2.0, drainTimeout: 1.0, http2: true, tls: $tls, streamFiberPoolSize: $poolSize));
            $server->listen();
            $future = Async::spawn($server->serve(...));
            $socket = Socket::connect('127.0.0.1', $server->port(), tls: $tls !== null, timeout: 3.0, alpn: ['h2', 'http/1.1']);
            try {
                if ($tls !== null) {
                    self::assertSame('h2', $socket->alpnProtocol());
                }
                if ($tls === null) {
                    // The preface need not arrive in a single TCP read.
                    $socket->write(substr(Frame::PREFACE, 0, 3));
                    Async::delay(0.001);
                    $socket->write(substr(Frame::PREFACE, 3) . Frame::encode(Frame::SETTINGS, 0, 0));
                } else {
                    $socket->write(Frame::PREFACE . Frame::encode(Frame::SETTINGS, 0, 0));
                }
                $client($socket, $server->port());
            } finally {
                $socket->close();
                $server->stop();
                $future->await();
            }
        });
    }

    private static function exact(Socket $socket, int $n): string
    {
        $buffer = '';
        while (strlen($buffer) < $n) {
            $chunk = $socket->read($n - strlen($buffer), 2.0);
            if ($chunk === null || $chunk === '') {
                throw new RuntimeException('Unexpected EOF');
            }
            $buffer .= $chunk;
        }
        return $buffer;
    }

    private static function frame(Socket $socket): Frame
    {
        $head = self::exact($socket, 9);
        $length = (ord($head[0]) << 16) | (ord($head[1]) << 8) | ord($head[2]);
        return new Frame(ord($head[3]), ord($head[4]), unpack('N', $head, 5)[1] & Frame::MAX_WINDOW, self::exact($socket, $length));
    }

    private static function request(int $id, string $path, string $method = 'GET', ?int $length = null, string $scheme = 'http'): string
    {
        $fields = [[':method', $method], [':scheme', $scheme], [':authority', 'localhost'], [':path', $path]];
        if ($length !== null) {
            $fields[] = ['content-length', (string) $length];
        }
        $encoded = new HpackEncoder()->encode($fields);
        return Frame::encode(Frame::HEADERS, Frame::END_HEADERS | ($length === null ? Frame::END_STREAM : 0), $id, $encoded);
    }

    /** @return array{array<int, string>, array<int, string>, list<int>} */
    private static function responses(Socket $socket, int $count): array
    {
        $decoder = new HpackDecoder();
        $status = [];
        $body = [];
        $completed = [];
        while (count($completed) < $count) {
            $frame = self::frame($socket);
            if ($frame->type === Frame::SETTINGS && !$frame->has(Frame::ACK)) {
                $socket->write(Frame::encode(Frame::SETTINGS, Frame::ACK, 0));
            } elseif ($frame->type === Frame::HEADERS) {
                $fields = array_column($decoder->decode($frame->payload), 1, 0);
                $status[$frame->streamId] = $fields[':status'];
                $body[$frame->streamId] = '';
                if ($frame->has(Frame::END_STREAM)) {
                    $completed[] = $frame->streamId;
                }
            } elseif ($frame->type === Frame::DATA) {
                $body[$frame->streamId] .= $frame->payload;
                $n = strlen($frame->payload);
                if ($n > 0) {
                    $socket->write(Frame::encode(Frame::WINDOW_UPDATE, 0, 0, pack('N', $n)));
                    if (!$frame->has(Frame::END_STREAM)) {
                        $socket->write(Frame::encode(Frame::WINDOW_UPDATE, 0, $frame->streamId, pack('N', $n)));
                    }
                }
                if ($frame->has(Frame::END_STREAM)) {
                    $completed[] = $frame->streamId;
                }
            } elseif ($frame->type === Frame::GOAWAY || $frame->type === Frame::RST_STREAM) {
                throw new RuntimeException('Unexpected HTTP/2 error frame');
            }
        }
        return [$status, $body, $completed];
    }

    public function testCleartextHttp1AndHttp2SharePort(): void
    {
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            $writer->text($request->protocolVersion . ' ' . $request->scheme . ' ' . $request->path);
        }, static function (Socket $h2, int $port): void {
            $h1 = Socket::connect('127.0.0.1', $port, timeout: 2.0);
            try {
                // This valid HTTP/1.0 request is shorter than the HTTP/2 preface.
                $h1->write("GET / HTTP/1.0\r\n\r\n");
                $response = '';
                while (($chunk = $h1->read(4096, 2.0)) !== null && $chunk !== '') {
                    $response .= $chunk;
                }
                self::assertStringContainsString('HTTP/1.1 200 OK', $response);
                self::assertStringEndsWith('1.0 http /', $response);
            } finally {
                $h1->close();
            }
            $h2->write(self::request(1, '/h2'));
            [$status, $body] = self::responses($h2, 1);
            self::assertSame('200', $status[1]);
            self::assertSame('2.0 http /h2', $body[1]);
        });
    }

    public function testTlsAlpnNegotiatesHttp1AndHttp2OnSamePort(): void
    {
        if (!extension_loaded('openssl')) {
            self::markTestSkipped('OpenSSL required');
        }
        $opensslConfig = tempnam(sys_get_temp_dir(), 'server-tls-cnf-');
        $pemFile = tempnam(sys_get_temp_dir(), 'server-tls-pem-');
        self::assertIsString($opensslConfig);
        self::assertIsString($pemFile);
        try {
            file_put_contents($opensslConfig, "[req]\ndistinguished_name=dn\n[dn]\n[ext]\nsubjectAltName=IP:127.0.0.1\nbasicConstraints=CA:TRUE\n");
            $key = openssl_pkey_new(['private_key_bits' => 2048, 'config' => $opensslConfig]);
            self::assertNotFalse($key);
            $csr = openssl_csr_new(['commonName' => '127.0.0.1'], $key, ['config' => $opensslConfig]);
            self::assertNotFalse($csr);
            $certificate = openssl_csr_sign($csr, null, $key, 1, ['config' => $opensslConfig, 'x509_extensions' => 'ext']);
            self::assertNotFalse($certificate);
            self::assertTrue(openssl_x509_export($certificate, $certificatePem));
            self::assertTrue(openssl_pkey_export($key, $keyPem));
            file_put_contents($pemFile, $certificatePem . $keyPem);
            Socket::useExtraCaFile($pemFile);
            $tls = new TlsConfig($pemFile, handshakeTimeout: 3.0);
            $cfg = new ServerConfig(port: 8443, http2: true, tls: $tls, streamFiberPoolSize: 16);
            $supervisor = new SupervisorConfig($cfg);
            self::assertSame($tls, $supervisor->server->tls);
            self::assertSame(16, $supervisor->server->streamFiberPoolSize);
            $service = ServiceDefinition::http('HTTPS', $cfg, static fn () => null);
            self::assertSame($tls, $service->server->tls);
            self::assertSame(16, $service->server->streamFiberPoolSize);
            self::assertSame('https://127.0.0.1:8443', $service->listenDisplay());
            $this->withServer(static function (Request $request, ResponseWriter $writer): void {
                $writer->text($request->protocolVersion . ' ' . $request->scheme);
            }, static function (Socket $h2, int $port): void {
                foreach ([['http/1.1'], []] as $alpn) {
                    $h1 = Socket::connect('127.0.0.1', $port, tls: true, timeout: 3.0, alpn: $alpn);
                    try {
                        self::assertSame($alpn === [] ? null : 'http/1.1', $h1->alpnProtocol());
                        $h1->write("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                        $response = '';
                        while (($chunk = $h1->read(4096, 2.0)) !== null && $chunk !== '') {
                            $response .= $chunk;
                        }
                        self::assertStringContainsString('HTTP/1.1 200 OK', $response);
                        self::assertStringEndsWith('1.1 https', $response);
                    } finally {
                        $h1->close();
                    }
                }
                $h2->write(self::request(1, '/', scheme: 'https'));
                [$status, $body] = self::responses($h2, 1);
                self::assertSame('200', $status[1]);
                self::assertSame('2.0 https', $body[1]);
            }, $tls);
        } finally {
            Socket::useExtraCaFile(null);
            unlink($opensslConfig);
            unlink($pemFile);
        }
    }

    public function testIndependentStreamsOnOneConnection(): void
    {
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            if ($request->path === '/slow') {
                Async::delay(0.04);
            }
            $writer->sendJsonRaw(json_encode(['path' => $request->path, 'protocol' => $request->protocolVersion, 'q' => $request->queryParam('q')], JSON_THROW_ON_ERROR));
        }, static function (Socket $socket): void {
            $socket->write(self::request(1, '/slow') . self::request(3, '/fast?q=42'));
            [$status, $body, $order] = self::responses($socket, 2);
            self::assertSame([3, 1], $order);
            self::assertSame('200', $status[1]);
            self::assertSame('200', $status[3]);
            self::assertSame(['path' => '/fast', 'protocol' => '2.0', 'q' => '42'], json_decode($body[3], true, flags: JSON_THROW_ON_ERROR));
        });
    }

    public function testIdleFiberIsReusedButRequestStateIsNot(): void
    {
        $handlers = [];
        $this->withServer(static function (Request $request, ResponseWriter $writer) use (&$handlers): void {
            $handlers[] = [Fiber::getCurrent(), $request->signal];
            $writer->text($request->path);
        }, static function (Socket $socket): void {
            $socket->write(self::request(1, '/first'));
            [, $body] = self::responses($socket, 1);
            self::assertSame('/first', $body[1]);
            $socket->write(self::request(3, '/second'));
            [, $body] = self::responses($socket, 1);
            self::assertSame('/second', $body[3]);
        });
        self::assertCount(2, $handlers);
        self::assertSame($handlers[0][0], $handlers[1][0]);
        self::assertNotSame($handlers[0][1], $handlers[1][1]);
        self::assertTrue($handlers[0][0]->isTerminated());
    }

    public function testDefaultStreamFibersAreNotReused(): void
    {
        self::assertSame(0, new ServerConfig()->streamFiberPoolSize);
        $handlers = [];
        $this->withServer(static function (Request $request, ResponseWriter $writer) use (&$handlers): void {
            $handlers[] = Fiber::getCurrent();
            $writer->text($request->path);
        }, static function (Socket $socket): void {
            $socket->write(self::request(1, '/first'));
            self::responses($socket, 1);
            $socket->write(self::request(3, '/second'));
            self::responses($socket, 1);
        }, poolSize: 0);
        self::assertCount(2, $handlers);
        self::assertNotSame($handlers[0], $handlers[1]);
        self::assertTrue($handlers[0]->isTerminated());
        self::assertTrue($handlers[1]->isTerminated());
    }

    public function testRepeatedMetadataAndDistinctHeadersRemainStreamLocal(): void
    {
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            $writer->json(['path' => $request->path, 'host' => $request->header('host'), 'cookie' => $request->header('cookie'), 'query' => $request->query]);
        }, static function (Socket $socket): void {
            $encoder = new HpackEncoder();
            $plain = [[':method', 'GET'], [':scheme', 'http'], [':authority', 'localhost'], [':path', '/same']];
            $requests = [
                1 => $plain,
                3 => $plain,
                5 => [...$plain, ['cookie', 'test=one']],
                7 => [[':method', 'GET'], [':scheme', 'http'], [':authority', 'other.localhost'], [':path', '/same?x=2']],
                9 => $plain,
            ];
            $wire = '';
            foreach ($requests as $id => $fields) {
                $wire .= Frame::encode(Frame::HEADERS, Frame::END_HEADERS | Frame::END_STREAM, $id, $encoder->encode($fields));
            }
            $socket->write($wire);
            [, $body] = self::responses($socket, count($requests));
            $decode = static fn (int $id): array => json_decode($body[$id], true, flags: JSON_THROW_ON_ERROR);
            self::assertSame($decode(1), $decode(3));
            self::assertSame('test=one', $decode(5)['cookie']);
            self::assertSame(['path' => '/same', 'host' => 'other.localhost', 'cookie' => null, 'query' => ['x' => '2']], $decode(7));
            self::assertSame($decode(1), $decode(9));
            self::assertNull($decode(9)['cookie']);
        });
    }

    public function testPingAndContinuation(): void
    {
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            $writer->text($request->header('x-test', 'missing'));
        }, static function (Socket $socket): void {
            $ping = 'pingtest';
            $socket->write(Frame::encode(Frame::PING, 0, 0, $ping));
            do {
                $frame = self::frame($socket);
                if ($frame->type === Frame::SETTINGS && !$frame->has(Frame::ACK)) {
                    $socket->write(Frame::encode(Frame::SETTINGS, Frame::ACK, 0));
                }
            } while ($frame->type !== Frame::PING);
            self::assertTrue($frame->has(Frame::ACK));
            self::assertSame($ping, $frame->payload);
            $block = new HpackEncoder()->encode([[':method', 'GET'], [':scheme', 'http'], [':authority', 'localhost'], [':path', '/'], ['x-test', 'continuation']]);
            $mid = intdiv(strlen($block), 2);
            $socket->write(Frame::encode(Frame::HEADERS, Frame::END_STREAM, 1, substr($block, 0, $mid))
                . Frame::encode(Frame::CONTINUATION, Frame::END_HEADERS, 1, substr($block, $mid)));
            [$status, $body] = self::responses($socket, 1);
            self::assertSame('200', $status[1]);
            self::assertSame('continuation', $body[1]);
        });
    }

    public function testStreamingUploadAndDownloadAcrossFlowControlWindows(): void
    {
        $data = str_repeat('abcdef', 20000);
        $length = strlen($data);
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            $writer->send($request->body->all());
        }, static function (Socket $socket) use ($data, $length): void {
            $socket->write(self::request(1, '/echo', 'POST', $length));
            $connectionWindow = Frame::INITIAL_WINDOW;
            $streamWindow = Frame::INITIAL_WINDOW;
            $sent = 0;
            while ($sent < $length) {
                $n = min($connectionWindow, $streamWindow, Frame::MAX_FRAME_SIZE, $length - $sent);
                if ($n === 0) {
                    $frame = self::frame($socket);
                    if ($frame->type === Frame::SETTINGS && !$frame->has(Frame::ACK)) {
                        $socket->write(Frame::encode(Frame::SETTINGS, Frame::ACK, 0));
                    } elseif ($frame->type === Frame::WINDOW_UPDATE) {
                        $credit = unpack('N', $frame->payload)[1];
                        if ($frame->streamId === 0) {
                            $connectionWindow += $credit;
                        } else {
                            $streamWindow += $credit;
                        }
                    }
                    continue;
                }
                $socket->write(Frame::encode(Frame::DATA, $sent + $n === $length ? Frame::END_STREAM : 0, 1, substr($data, $sent, $n)));
                $sent += $n;
                $connectionWindow -= $n;
                $streamWindow -= $n;
            }
            [$status, $body] = self::responses($socket, 1);
            self::assertSame('200', $status[1]);
            self::assertSame($data, $body[1]);
        });
    }

    public function testStreamCancellationDoesNotCloseSiblingStream(): void
    {
        $cancelObserved = false;
        $this->withServer(static function (Request $request, ResponseWriter $writer) use (&$cancelObserved): void {
            if ($request->path === '/cancel') {
                Async::delay(0.04);
                $cancelObserved = $request->signal->aborted();
                $request->signal->throwIfAborted();
            }
            $writer->text('ok');
        }, static function (Socket $socket): void {
            $socket->write(self::request(1, '/cancel'));
            Async::delay(0.01);
            $socket->write(Frame::encode(Frame::RST_STREAM, 0, 1, pack('N', 8)) . self::request(3, '/other'));
            [$status, $body] = self::responses($socket, 1);
            self::assertSame('200', $status[3]);
            self::assertSame('ok', $body[3]);
            Async::delay(0.05);
        });
        self::assertTrue($cancelObserved);
    }

    public function testSseAndFileDoNotCloseConnection(): void
    {
        $file = tempnam(sys_get_temp_dir(), 'h2-file-');
        self::assertIsString($file);
        $content = str_repeat('file-content', 10000);
        file_put_contents($file, $content);
        try {
            $this->withServer(static function (Request $request, ResponseWriter $writer) use ($file): void {
                if ($request->path === '/file') {
                    $writer->file($file);
                } else {
                    $writer->sse(['one', 'two']);
                }
            }, static function (Socket $socket) use ($content): void {
                $socket->write(self::request(1, '/events') . self::request(3, '/file'));
                [$status, $body] = self::responses($socket, 2);
                self::assertSame('200', $status[1]);
                self::assertSame("data: one\n\ndata: two\n\n", $body[1]);
                self::assertSame('200', $status[3]);
                self::assertSame($content, $body[3]);
            });
        } finally {
            unlink($file);
        }
    }

    public function testResponseStreamingAndHead(): void
    {
        $this->withServer(static function (Request $request, ResponseWriter $writer): void {
            if ($request->method === 'HEAD') {
                $writer->text('head');
                return;
            }
            $writer->stream((static function (): iterable {
                yield 'first';
                Async::delay(0.01);
                yield 'second';
            })());
        }, static function (Socket $socket): void {
            $socket->write(self::request(1, '/stream') . self::request(3, '/head', 'HEAD'));
            [$status, $body] = self::responses($socket, 2);
            self::assertSame('200', $status[1]);
            self::assertSame('firstsecond', $body[1]);
            self::assertSame('', $body[3]);
        });
    }
}
