<?php

declare(strict_types=1);

namespace Owner888\Server\Test\WebSocket;

use Owner888\Async\Async;
use Owner888\Async\Loop;
use Owner888\Server\Connection;
use Owner888\Server\WebSocket\Frame;
use Owner888\Server\WebSocket\FrameCodec;
use Owner888\Server\WebSocket\Opcode;
use Owner888\Server\WebSocket\WebSocketError;
use PHPUnit\Framework\TestCase;

final class FrameCodecTest extends TestCase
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
     * @return array{0: Connection, 1: Connection}
     */
    private function socketPair(): array
    {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        self::assertIsArray($pair);
        return [new Connection($pair[0]), new Connection($pair[1])];
    }

    public function testRoundTripSmallMediumAndLargeMaskedFrames(): void
    {
        Async::run(function (): void {
            [$client, $server] = $this->socketPair();
            try {
                $cases = [
                    Frame::text('hello websocket'),
                    Frame::binary(random_bytes(512)),       // 16-bit length (126..65535)
                    Frame::binary(random_bytes(70000)),     // 64-bit length (> 65535)
                    Frame::ping('heartbeat'),
                    Frame::close(1000, 'bye'),
                ];

                $writer = Async::spawn(static function () use ($client, $cases): void {
                    foreach ($cases as $frame) {
                        $client->write(FrameCodec::encode($frame, mask: true));
                    }
                    $client->close();
                });

                foreach ($cases as $expected) {
                    $actual = FrameCodec::readFrame($server, 1024 * 1024, requireMask: true);
                    self::assertNotNull($actual);
                    self::assertSame($expected->opcode, $actual->opcode);
                    self::assertSame($expected->fin, $actual->fin);
                    self::assertSame($expected->payload, $actual->payload);
                }

                // Clean EOF after all frames read
                self::assertNull(FrameCodec::readFrame($server, 1024 * 1024, requireMask: true));
                $writer->await();
            } finally {
                $client->close();
                $server->close();
            }
        });
    }

    public function testCloseFrameCodeAndReasonParsing(): void
    {
        $close = Frame::close(1008, 'policy violation');
        self::assertSame(1008, $close->closeCode());
        self::assertSame('policy violation', $close->closeReason());

        $emptyClose = new Frame(Opcode::Close, '');
        self::assertNull($emptyClose->closeCode());
        self::assertSame('', $emptyClose->closeReason());
    }

    public function testRejectsUnmaskedClientFrameWith1002(): void
    {
        Async::run(function (): void {
            [$client, $server] = $this->socketPair();
            try {
                $client->write(FrameCodec::encode(Frame::text('unmasked'), mask: false));

                try {
                    FrameCodec::readFrame($server, 1024, requireMask: true);
                    self::fail('Expected WebSocketError 1002');
                } catch (WebSocketError $e) {
                    self::assertSame(1002, $e->closeCode);
                }
            } finally {
                $client->close();
                $server->close();
            }
        });
    }

    public function testRejectsNonZeroRsvBitsWith1002(): void
    {
        Async::run(function (): void {
            [$client, $server] = $this->socketPair();
            try {
                // FIN=1, RSV1=1, opcode=Text, MASK=1, len=0, 4-byte mask
                $client->write("\xC1\x80\x01\x02\x03\x04");

                try {
                    FrameCodec::readFrame($server, 1024, requireMask: true);
                    self::fail('Expected WebSocketError 1002 for RSV1');
                } catch (WebSocketError $e) {
                    self::assertSame(1002, $e->closeCode);
                }
            } finally {
                $client->close();
                $server->close();
            }
        });
    }

    public function testRejectsFragmentedControlFrameWith1002(): void
    {
        Async::run(function (): void {
            [$client, $server] = $this->socketPair();
            try {
                // FIN=0, opcode=Ping (0x9), MASK=1, len=0
                $client->write("\x09\x80\x01\x02\x03\x04");

                try {
                    FrameCodec::readFrame($server, 1024, requireMask: true);
                    self::fail('Expected WebSocketError 1002 for fragmented Ping');
                } catch (WebSocketError $e) {
                    self::assertSame(1002, $e->closeCode);
                }
            } finally {
                $client->close();
                $server->close();
            }
        });
    }

    public function testRejectsOversizedFrameWith1009(): void
    {
        Async::run(function (): void {
            [$client, $server] = $this->socketPair();
            try {
                $client->write(FrameCodec::encode(Frame::binary(str_repeat('A', 200)), mask: true));

                try {
                    FrameCodec::readFrame($server, 100, requireMask: true);
                    self::fail('Expected WebSocketError 1009');
                } catch (WebSocketError $e) {
                    self::assertSame(1009, $e->closeCode);
                }
            } finally {
                $client->close();
                $server->close();
            }
        });
    }
}
