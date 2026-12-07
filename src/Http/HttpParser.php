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

        $lines = explode("\r\n", $rawHeaders);
        $requestLine = array_shift($lines);
        if ($requestLine === null || $requestLine === '') {
            throw new ProtocolException(400, 'Empty request line');
        }

        // METHOD SP request-target SP HTTP/1.x
        if (!preg_match('~^([A-Z]+)\s+([^\x00-\x20\x7f]+)\s+HTTP/(\d+)\.(\d+)$~', $requestLine, $matches)) {
            throw new ProtocolException(400, 'Malformed request line');
        }

        $method = $matches[1];
        $target = $matches[2];
        $major = $matches[3];
        $minor = $matches[4];
        if ($major !== '1' || ($minor !== '0' && $minor !== '1')) {
            throw new ProtocolException(505, "Unsupported HTTP version HTTP/{$major}.{$minor}");
        }
        $protocolVersion = "{$major}.{$minor}";

        $headers = [];
        foreach ($lines as $line) {
            $colon = strpos($line, ':');
            if ($colon === false || $colon === 0) {
                throw new ProtocolException(400, 'Malformed header line');
            }
            $name = substr($line, 0, $colon);
            // RFC 9110 token characters only (no whitespace before colon)
            if (!preg_match('/^[!#$%&\'*+\-.^_`|~0-9A-Za-z]+$/', $name)) {
                throw new ProtocolException(400, 'Invalid header name');
            }
            $value = trim(substr($line, $colon + 1), " \t");
            if (preg_match('/[\x00-\x08\x0A-\x1F\x7F]/', $value)) {
                throw new ProtocolException(400, 'Invalid control character in header value');
            }
            $headers[strtolower($name)][] = $value;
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
