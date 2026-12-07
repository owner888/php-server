<?php

declare(strict_types=1);

namespace Owner888\Server\Test\WebSocket;

use Owner888\Async\AbortSignal;
use Owner888\Server\Http\ProtocolException;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\RequestBody;
use Owner888\Server\WebSocket\Handshake;
use PHPUnit\Framework\TestCase;

final class HandshakeTest extends TestCase
{
    /**
     * @param array<string, list<string>> $headers
     */
    private function makeRequest(
        array $headers = [],
        string $method = 'GET',
        string $version = '1.1',
    ): Request {
        return new Request(
            method: $method,
            target: '/ws',
            path: '/ws',
            queryString: '',
            query: [],
            protocolVersion: $version,
            headers: $headers,
            body: RequestBody::empty(),
            remoteAddress: '127.0.0.1:12345',
            signal: AbortSignal::never(),
        );
    }

    public function testAcceptKeyMatchesRfc6455TestVector(): void
    {
        // RFC 6455 §1.3 canonical test vector
        self::assertSame(
            's3pPLMBiTxaQ9kYGzzhZRbK+xOo=',
            Handshake::acceptKey('dGhlIHNhbXBsZSBub25jZQ=='),
        );
    }

    public function testValidatesValidHandshakeAndBuilds101Response(): void
    {
        $req = $this->makeRequest([
            'host' => ['example.com'],
            'upgrade' => ['WebSocket'],
            'connection' => ['keep-alive, Upgrade'],
            'sec-websocket-key' => ['dGhlIHNhbXBsZSBub25jZQ=='],
            'sec-websocket-version' => ['13'],
            'sec-websocket-protocol' => ['chat, superchat'],
        ]);

        self::assertTrue(Handshake::isUpgradeRequest($req));
        $key = Handshake::validate($req);
        self::assertSame('dGhlIHNhbXBsZSBub25jZQ==', $key);
        self::assertSame(['chat', 'superchat'], Handshake::requestedSubprotocols($req));

        $raw = Handshake::buildResponse($key, 'chat', ['X-Server' => 'php-server']);
        self::assertStringStartsWith("HTTP/1.1 101 Switching Protocols\r\n", $raw);
        self::assertStringContainsString("Upgrade: websocket\r\n", $raw);
        self::assertStringContainsString("Connection: Upgrade\r\n", $raw);
        self::assertStringContainsString("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n", $raw);
        self::assertStringContainsString("Sec-WebSocket-Protocol: chat\r\n", $raw);
        self::assertStringContainsString("X-Server: php-server\r\n", $raw);
        self::assertStringEndsWith("\r\n\r\n", $raw);
    }

    public function testRejectsUnsupportedVersionWith426(): void
    {
        $req = $this->makeRequest([
            'host' => ['example.com'],
            'upgrade' => ['websocket'],
            'connection' => ['Upgrade'],
            'sec-websocket-key' => ['dGhlIHNhbXBsZSBub25jZQ=='],
            'sec-websocket-version' => ['8'],
        ]);

        try {
            Handshake::validate($req);
            self::fail('Expected 426 ProtocolException');
        } catch (ProtocolException $e) {
            self::assertSame(426, $e->statusCode);
        }
    }

    public function testRejectsInvalidKeyAndNonGetMethodWith400(): void
    {
        $badKey = $this->makeRequest([
            'host' => ['example.com'],
            'upgrade' => ['websocket'],
            'connection' => ['Upgrade'],
            'sec-websocket-key' => ['not-16-bytes'],
            'sec-websocket-version' => ['13'],
        ]);

        try {
            Handshake::validate($badKey);
            self::fail('Expected 400 for invalid key');
        } catch (ProtocolException $e) {
            self::assertSame(400, $e->statusCode);
        }

        $postReq = $this->makeRequest([
            'host' => ['example.com'],
            'upgrade' => ['websocket'],
            'connection' => ['Upgrade'],
            'sec-websocket-key' => ['dGhlIHNhbXBsZSBub25jZQ=='],
            'sec-websocket-version' => ['13'],
        ], method: 'POST');

        self::assertFalse(Handshake::isUpgradeRequest($postReq));
        try {
            Handshake::validate($postReq);
            self::fail('Expected 400 for POST');
        } catch (ProtocolException $e) {
            self::assertSame(400, $e->statusCode);
        }
    }
}
