# Architecture — `owner888/php-server`

## 1. System Overview

`owner888/php-server` is a Fiber-native, pure-PHP network server built directly on top of `owner888/php-async`.

```text
                    +-------------------------------------------+
                    |         Nginx / Caddy (Edge Proxy)        |
                    |   TLS / HTTP2-3 / WAF / Slowloris Guard   |
                    +---------------------+---------------------+
                                          | HTTP/1.1 (Keep-Alive / Chunked / SSE / WS)
                                          v
                    +-------------------------------------------+
                    |      owner888/php-server (per worker)     |
                    |                                           |
                    |  Loop (PHP 8.6 Io\Poll epoll/kqueue)      |
                    |    └─ Accept Fiber (stream_socket_server) |
                    |         └─ Connection Fiber (per TCP)     |
                    |              ├─ Connection (backpressure) |
                    |              ├─ HttpParser (strict 1.1)   |
                    |              ├─ Request + RequestBody     |
                    |              └─ ResponseWriter (stream)   |
                    |                   └─ Handler(req, writer) |
                    +-------------------------------------------+
                                          |
               Same Loop & Fiber runtime (zero bridge overhead)
                                          v
          owner888/php-http / owner888/php-mysql / owner888/php-redis
```

## 2. Key Technical Decisions

### D1. Build directly on `owner888/php-async` (`Loop::scheduler()`)
- **Decision**: Use `Owner888\Async\Loop`, `Async::spawn()`, `Deferred`, and `AbortController` directly rather than introducing a second event loop or Workerman adapter.
- **Reason**: `owner888/php-async` already switches automatically to native `Io\Poll\Context` (epoll on Linux, kqueue on macOS) on PHP 8.6+, falls back to `stream_select()` on PHP 8.4/8.5, and supports host-supplied `Scheduler` injection. Sharing one runtime eliminates double scheduling bridges (`ClientLoop`) across HTTP server, HTTP client, MySQL, and Redis.
- **Alternative rejected**: Wrapping `Workerman\Events\Fiber` or `Revolt` directly — keeps two competing loop abstractions and callback wrappers.

### D2. One Fiber per accepted TCP connection, sequential Keep-Alive loop
- **Decision**: Each accepted TCP connection spawns one Fiber that loops over HTTP/1.1 requests on that connection until `Connection: close`, idle timeout, protocol error, or server shutdown.
- **Reason**: HTTP/1.1 connections are inherently ordered (one response at a time). One Fiber per connection keeps parsing buffers local to the Fiber stack, guarantees strict response ordering, avoids per-request Fiber allocation on Keep-Alive connections, and makes backpressure trivial.
- **Trade-off**: Each idle Keep-Alive connection holds ~3–4 KB of Fiber/object state; bounded cleanly via `idleTimeout` and `maxConnections`.

### D3. Native Backpressure via Fiber-suspending `Connection::write()`
- **Decision**: `Connection::write(string $data)` writes non-blockingly via `fwrite()`; when the OS send buffer fills (`fwrite` returns `0`), it suspends the calling Fiber on `Loop::scheduler()->onWritable()` until the kernel drains or the peer disconnects/times out.
- **Reason**: Unlike callback-based servers that queue arbitrarily large `$sendBuffer` strings in PHP heap and require `onBufferFull`/`onBufferDrain` state machines, suspending directly inside `write()` propagates backpressure naturally to any `Generator` producer (file reader, DB cursor, upstream LLM stream).
- **Trade-off**: Write stall timeout (`writeTimeout`) is mandatory so a stalled peer cannot pin a Fiber forever.

### D4. Streaming-first `RequestBody` and `ResponseWriter`
- **Decision**:
  - `RequestBody` implements `IteratorAggregate<int, string>` and yields chunks lazily from the socket (`Content-Length` or `Transfer-Encoding: chunked`) while also offering `all()` / `json()` helpers for normal API requests. Unconsumed request body bytes are drained (up to a safe limit) or cause the connection to close so Keep-Alive framing never desynchronizes.
  - `ResponseWriter` exposes both convenience methods (`send()`, `json()`, `text()`, `file()`) and streaming primitives (`write()`, `stream(iterable)`, `sse(iterable)`, `end()`). Calling `write()` without a pre-set `Content-Length` automatically switches the response to `Transfer-Encoding: chunked`.
- **Reason**: Uniform ergonomics for both 10-line JSON handlers and multi-gigabyte streaming proxies without changing abstractions.

### D5. Strict HTTP/1.1 Security Boundaries
- **Decision**:
  - Enforce `maxHeaderBytes` (default 16 KB) and `maxBodyBytes` (default 32 MB, aligned with AI gateway multimodal payloads).
  - Reject requests carrying both `Transfer-Encoding` and `Content-Length` (`400 Bad Request` + close) to prevent HTTP Request Smuggling (RFC 9112 §6.3).
  - Reject invalid request lines, control characters in header names/values, duplicate conflicting `Content-Length`, and negative lengths (`400`).
  - Strip duplicate/conflicting framing headers on outgoing responses and forbid sending `0\r\n\r\n` if a streamed response aborts mid-flight.
  - Close SSE responses cleanly on completion (`Connection: close` + EOF) because SSE is close-delimited when not chunked.

### D6. Phased Multi-Process Architecture (M3)
- **Decision**: Deliver a rock-solid single-process Fiber kernel in M1 first, WebSocket in M2, and add `pcntl_fork` + `SO_REUSEPORT` Master/Worker process supervision with graceful `reload` in M3.
- **Reason**: Validating protocol correctness, streaming backpressure, cancellation, and benchmarks in a single deterministic process first prevents concurrency bugs from hiding behind multi-process complexity.

## 3. Engineering Log

- **2026-12-07 (M0)**: Initialized repository following the MyPHP workflow (`README.md`, `AGENTS.md`, `docs/architecture.md`, `ROADMAP.md`), aligned with the `owner888/php-*` package family (`PHP >= 8.4`, `owner888/php-async ^1.0`, PHPUnit 11/12).
