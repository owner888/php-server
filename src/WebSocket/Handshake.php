<?php

declare(strict_types=1);

namespace Owner888\Server\WebSocket;

use Owner888\Server\Http\ProtocolException;
use Owner888\Server\Http\Request;

/**
 * RFC 6455 §4.2 server-side opening handshake validator and 101 response builder.
 */
final class Handshake
{
    public const string GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

    /**
     * Quick check whether `$request` is attempting a WebSocket upgrade.
     */
    public static function isUpgradeRequest(Request $request): bool
    {
        if ($request->method !== 'GET') {
            return false;
        }

        $upgrade = self::tokens($request->headerValues('upgrade'));
        $connection = self::tokens($request->headerValues('connection'));

        return in_array('websocket', $upgrade, true) && in_array('upgrade', $connection, true);
    }

    /**
     * Validate all RFC 6455 §4.2.1 requirements and return the validated `Sec-WebSocket-Key`.
     *
     * @throws ProtocolException with status 400 (bad handshake) or 426 (unsupported version)
     */
    public static function validate(Request $request): string
    {
        if ($request->method !== 'GET') {
            throw new ProtocolException(400, 'WebSocket upgrade requires GET method');
        }
        if ($request->protocolVersion !== '1.1') {
            throw new ProtocolException(400, 'WebSocket upgrade requires HTTP/1.1');
        }
        if (!in_array('websocket', self::tokens($request->headerValues('upgrade')), true)) {
            throw new ProtocolException(400, 'Missing or invalid Upgrade: websocket header');
        }
        if (!in_array('upgrade', self::tokens($request->headerValues('connection')), true)) {
            throw new ProtocolException(400, 'Missing Connection: Upgrade header');
        }

        $version = trim((string) ($request->header('sec-websocket-version') ?? ''));
        if ($version !== '13') {
            throw new ProtocolException(426, 'Unsupported Sec-WebSocket-Version; version 13 required');
        }

        $key = trim((string) ($request->header('sec-websocket-key') ?? ''));
        $decoded = base64_decode($key, true);
        if ($key === '' || $decoded === false || strlen($decoded) !== 16) {
            throw new ProtocolException(400, 'Invalid Sec-WebSocket-Key header');
        }

        return $key;
    }

    /**
     * Compute the RFC 6455 `Sec-WebSocket-Accept` value for `$clientKey`.
     */
    public static function acceptKey(string $clientKey): string
    {
        return base64_encode(sha1($clientKey . self::GUID, true));
    }

    /**
     * Extract client-offered subprotocols from `Sec-WebSocket-Protocol`.
     *
     * @return list<string>
     */
    public static function requestedSubprotocols(Request $request): array
    {
        $result = [];
        foreach ($request->headerValues('sec-websocket-protocol') as $raw) {
            foreach (explode(',', $raw) as $part) {
                $token = trim($part);
                if ($token !== '') {
                    $result[] = $token;
                }
            }
        }
        return $result;
    }

    /**
     * Build the raw `HTTP/1.1 101 Switching Protocols` response head.
     *
     * @param array<string, string|list<string>> $extraHeaders
     */
    public static function buildResponse(
        string $clientKey,
        ?string $subprotocol = null,
        array $extraHeaders = [],
    ): string {
        $lines = [
            'HTTP/1.1 101 Switching Protocols',
            'Upgrade: websocket',
            'Connection: Upgrade',
            'Sec-WebSocket-Accept: ' . self::acceptKey($clientKey),
        ];

        if ($subprotocol !== null && $subprotocol !== '') {
            if (strpbrk($subprotocol, "\r\n") !== false) {
                throw new ProtocolException(400, 'Invalid subprotocol header value');
            }
            $lines[] = "Sec-WebSocket-Protocol: {$subprotocol}";
        }

        $reserved = [
            'upgrade' => true,
            'connection' => true,
            'sec-websocket-accept' => true,
            'sec-websocket-protocol' => true,
            'content-length' => true,
            'transfer-encoding' => true,
        ];

        foreach ($extraHeaders as $name => $value) {
            $nameStr = (string) $name;
            if (isset($reserved[strtolower($nameStr)]) || strpbrk($nameStr, ":\r\n") !== false) {
                continue;
            }
            $values = is_array($value) ? $value : [$value];
            foreach ($values as $v) {
                $vStr = (string) $v;
                if (strpbrk($vStr, "\r\n") !== false) {
                    continue;
                }
                $lines[] = "{$nameStr}: {$vStr}";
            }
        }

        return implode("\r\n", $lines) . "\r\n\r\n";
    }

    /**
     * @param list<string> $headerValues
     * @return list<string>
     */
    private static function tokens(array $headerValues): array
    {
        $tokens = [];
        foreach ($headerValues as $raw) {
            foreach (explode(',', $raw) as $part) {
                $t = strtolower(trim($part));
                if ($t !== '') {
                    $tokens[] = $t;
                }
            }
        }
        return $tokens;
    }
}
