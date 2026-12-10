<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Owner888\Server\Connection;
use Owner888\Server\ServerConfig;
use Owner888\Server\ServerError;

/**
 * Strict RFC 9112 HTTP/1.1 request parser.
 */
final class HttpParser
{
    /** RFC 9110 token characters for header field names */
    private const string TOKEN_CHARS = "!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

    /** Disallowed control characters in header field values (0x00-0x08, 0x0A-0x1F, 0x7F) */
    private const string HEADER_VALUE_CTL = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x0A\x0B\x0C\x0D\x0E\x0F\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1A\x1B\x1C\x1D\x1E\x1F\x7F";

    /** Disallowed characters in request-target (0x00-0x20, 0x7F) */
    private const string TARGET_DISALLOWED = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1A\x1B\x1C\x1D\x1E\x1F\x20\x7F";

    /** Fast O(1) whitelist for standard HTTP methods (skips ctype_upper) */
    private const array COMMON_METHODS = [
        'GET' => true,
        'POST' => true,
        'PUT' => true,
        'DELETE' => true,
        'PATCH' => true,
        'HEAD' => true,
        'OPTIONS' => true,
    ];

    /** Fast lowercase map for the most common HTTP/1.1 request header names */
    private const array COMMON_HEADERS = [
        'Host' => 'host',
        'host' => 'host',
        'User-Agent' => 'user-agent',
        'user-agent' => 'user-agent',
        'Accept' => 'accept',
        'accept' => 'accept',
        'Accept-Encoding' => 'accept-encoding',
        'accept-encoding' => 'accept-encoding',
        'Accept-Language' => 'accept-language',
        'Connection' => 'connection',
        'connection' => 'connection',
        'Content-Length' => 'content-length',
        'content-length' => 'content-length',
        'Content-Type' => 'content-type',
        'content-type' => 'content-type',
        'Authorization' => 'authorization',
        'Cookie' => 'cookie',
        'Origin' => 'origin',
        'Referer' => 'referer',
        'Upgrade' => 'upgrade',
        'Transfer-Encoding' => 'transfer-encoding',
    ];

    /**
     * Parse the next HTTP/1.1 request from `$connection`.
     *
     * Returns `null` on a clean idle EOF before any request bytes arrive.
     *
     * @throws ProtocolException on malformed framing or violated limits
     */
    public static function parse(Connection $connection, ServerConfig $config, float $readTimeout): ?Request
    {
        try {
            $rawHeaders = $connection->readUntil("\r\n\r\n", $config->maxHeaderBytes, $readTimeout);
        } catch (ServerError $e) {
            if (str_contains($e->getMessage(), 'exceeded limit')) {
                throw new ProtocolException(431, 'Request Header Fields Too Large');
            }
            throw $e;
        }

        if ($rawHeaders === null) {
            return null;
        }

        $totalLen = strlen($rawHeaders);
        $firstCrlf = strpos($rawHeaders, "\r\n");
        $reqLineEnd = $firstCrlf === false ? $totalLen : $firstCrlf;

        if ($reqLineEnd === 0) {
            throw new ProtocolException(400, 'Empty request line');
        }

        // Fast RFC 9112 request-line parsing directly on $rawHeaders: METHOD SP request-target SP HTTP/1.x
        $sp1 = strpos($rawHeaders, ' ');
        if ($sp1 === false || $sp1 === 0 || $sp1 >= $reqLineEnd) {
            throw new ProtocolException(400, 'Malformed request line');
        }
        $sp2 = strpos($rawHeaders, ' ', $sp1 + 1);
        if ($sp2 === false || $sp2 >= $reqLineEnd || $sp2 <= $sp1 + 1) {
            throw new ProtocolException(400, 'Malformed request line');
        }
        // Fallback to last space in request line if extra spaces existed around target
        $nextSp = strpos($rawHeaders, ' ', $sp2 + 1);
        if ($nextSp !== false && $nextSp < $reqLineEnd) {
            $sp2 = strrpos($rawHeaders, ' ', $reqLineEnd - $totalLen);
            if ($sp2 === false || $sp2 <= $sp1 + 1) {
                throw new ProtocolException(400, 'Malformed request line');
            }
        }

        $method = substr($rawHeaders, 0, $sp1);
        $tStart = $sp1 + 1;
        $tLen = $sp2 - $tStart;
        $target = ($rawHeaders[$tStart] === ' ' || $rawHeaders[$tStart] === "\t" || $rawHeaders[$sp2 - 1] === ' ' || $rawHeaders[$sp2 - 1] === "\t")
            ? trim(substr($rawHeaders, $tStart, $tLen), " \t")
            : substr($rawHeaders, $tStart, $tLen);
        $proto = substr($rawHeaders, $sp2 + 1, $reqLineEnd - $sp2 - 1);

        if ((!isset(self::COMMON_METHODS[$method]) && !ctype_upper($method)) || $target === '' || strcspn($target, self::TARGET_DISALLOWED) !== strlen($target)) {
            throw new ProtocolException(400, 'Malformed request line');
        }

        if ($proto === 'HTTP/1.1') {
            $protocolVersion = '1.1';
        } elseif ($proto === 'HTTP/1.0') {
            $protocolVersion = '1.0';
        } elseif (preg_match('~^HTTP/(\d+)\.(\d+)$~', $proto, $vm)) {
            throw new ProtocolException(505, "Unsupported HTTP version HTTP/{$vm[1]}.{$vm[2]}");
        } else {
            throw new ProtocolException(400, 'Malformed request line');
        }

        // Zero-explode pointer-offset header parsing
        $headers = [];
        if ($firstCrlf !== false) {
            $pos = $firstCrlf + 2;
            while ($pos < $totalLen) {
                $lineEnd = strpos($rawHeaders, "\r\n", $pos);
                if ($lineEnd === false) {
                    $lineEnd = $totalLen;
                }
                $colon = strpos($rawHeaders, ':', $pos);
                if ($colon === false || $colon >= $lineEnd || $colon === $pos) {
                    throw new ProtocolException(400, 'Malformed header line');
                }
                $nameLen = $colon - $pos;
                $name = substr($rawHeaders, $pos, $nameLen);
                // Common headers are pre-validated RFC 9110 tokens; skip strspn + strtolower
                $lower = self::COMMON_HEADERS[$name] ?? null;
                if ($lower === null) {
                    if (strspn($name, self::TOKEN_CHARS) !== $nameLen) {
                        throw new ProtocolException(400, 'Invalid header name');
                    }
                    $lower = strtolower($name);
                }
                $vStart = $colon + 1;
                if ($vStart < $lineEnd && $rawHeaders[$vStart] === ' ') {
                    $vStart++;
                }
                if ($vStart >= $lineEnd) {
                    $value = '';
                } elseif ($rawHeaders[$vStart] === ' ' || $rawHeaders[$vStart] === "\t" || $rawHeaders[$lineEnd - 1] === ' ' || $rawHeaders[$lineEnd - 1] === "\t") {
                    $value = trim(substr($rawHeaders, $vStart, $lineEnd - $vStart), " \t");
                } else {
                    $value = substr($rawHeaders, $vStart, $lineEnd - $vStart);
                }
                if ($value !== '' && strcspn($value, self::HEADER_VALUE_CTL) !== strlen($value)) {
                    throw new ProtocolException(400, 'Invalid control character in header value');
                }
                $headers[$lower][] = $value;
                $pos = $lineEnd + 2;
            }
        }

        if ($protocolVersion === '1.1' && !isset($headers['host'])) {
            throw new ProtocolException(400, 'Missing Host header');
        }

        // RFC 9112 §6.3: reject Transfer-Encoding + Content-Length together (request smuggling guard)
        $hasTransferEncoding = isset($headers['transfer-encoding']);
        $hasContentLength = isset($headers['content-length']);
        if ($hasTransferEncoding && $hasContentLength) {
            throw new ProtocolException(400, 'Conflicting Transfer-Encoding and Content-Length headers');
        }

        $body = RequestBody::empty();
        if ($hasTransferEncoding) {
            $encodings = array_map(
                static fn (string $v): string => strtolower(trim($v)),
                explode(',', implode(',', $headers['transfer-encoding'])),
            );
            if ($encodings === [] || $encodings[array_key_last($encodings)] !== 'chunked') {
                throw new ProtocolException(400, 'Unsupported Transfer-Encoding');
            }
            $body = RequestBody::chunked($connection, $config->maxBodyBytes, $config->bodyTimeout);
        } elseif ($hasContentLength) {
            $length = self::parseContentLength($headers['content-length']);
            if ($length > $config->maxBodyBytes) {
                throw new ProtocolException(413, "Request body exceeds limit of {$config->maxBodyBytes} bytes");
            }
            if ($length > 0) {
                $body = RequestBody::fixed($connection, $length, $config->maxBodyBytes, $config->bodyTimeout);
            }
        }

        $qPos = strpos($target, '?');
        $path = $qPos !== false ? substr($target, 0, $qPos) : $target;
        $queryString = $qPos !== false ? substr($target, $qPos + 1) : '';
        $query = [];
        if ($queryString !== '') {
            parse_str($queryString, $query);
        }

        return new Request(
            method: $method,
            target: $target,
            path: $path,
            queryString: $queryString,
            query: $query,
            protocolVersion: $protocolVersion,
            headers: $headers,
            body: $body,
            remoteAddress: $connection->remoteAddress,
            signal: $connection->signal,
        );
    }

    /**
     * @param list<string> $values
     */
    private static function parseContentLength(array $values): int
    {
        $resolved = null;
        foreach ($values as $raw) {
            foreach (explode(',', $raw) as $part) {
                $trimmed = trim($part);
                if ($trimmed === '' || !ctype_digit($trimmed)) {
                    throw new ProtocolException(400, 'Invalid Content-Length header');
                }
                $val = (int) $trimmed;
                if ($resolved !== null && $resolved !== $val) {
                    throw new ProtocolException(400, 'Conflicting Content-Length headers');
                }
                $resolved = $val;
            }
        }

        return $resolved ?? 0;
    }
}
