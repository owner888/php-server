<?php

declare(strict_types=1);

namespace Owner888\Server\Http;

use Owner888\Async\AbortSignal;

/**
 * Immutable HTTP request passed to the server handler.
 */
final readonly class Request
{
    /**
     * @param array<string, mixed> $query Parsed query string parameters
     * @param array<string, list<string>> $headers Lowercase header name => list of values
     */
    public function __construct(
        public string $method,
        public string $target,
        public string $path,
        public string $queryString,
        public array $query,
        public string $protocolVersion,
        public array $headers,
        public RequestBody $body,
        public string $remoteAddress,
        public AbortSignal $signal,
        public string $scheme = 'http',
    ) {
    }

    /**
     * Return the first value of a header (case-insensitive), or `$default` if absent.
     */
    public function header(string $name, ?string $default = null): ?string
    {
        $values = $this->headers[strtolower($name)] ?? null;
        return $values !== null ? $values[0] : $default;
    }

    /**
     * Return all values of a header (case-insensitive).
     *
     * @return list<string>
     */
    public function headerValues(string $name): array
    {
        return $this->headers[strtolower($name)] ?? [];
    }

    public function queryParam(string $key, mixed $default = null): mixed
    {
        return $this->query[$key] ?? $default;
    }

    public function contentLength(): ?int
    {
        $raw = $this->header('content-length');
        return $raw !== null && ctype_digit($raw) ? (int) $raw : null;
    }

    public function keepAlive(): bool
    {
        if (!isset($this->headers['connection'])) {
            return $this->protocolVersion !== '1.0';
        }
        $values = $this->headers['connection'];
        $connection = strtolower(count($values) === 1 ? $values[0] : implode(',', $values));
        if ($this->protocolVersion === '1.0') {
            return str_contains($connection, 'keep-alive');
        }
        return !str_contains($connection, 'close');
    }
}
