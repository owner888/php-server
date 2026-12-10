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

### D7. Native HTTP/2 and TLS negotiation (M7)
- **Decision**: Opt in with `ServerConfig::http2`. For cleartext, detect the HTTP/2 preface without consuming the first request bytes; fall back to HTTP/1.x as soon as the prefix differs. With explicit `TlsConfig`, negotiate TLS 1.2/1.3 and select HTTP/2 via ALPN, falling back to HTTP/1.1 when ALPN is absent. The default plain HTTP/1.1 listener does not run protocol detection or TLS. HTTP/2 has one connection reader and one Fiber per request stream, with a connection-wide write mutex and per-stream output serialization.
- **Reuse**: `owner888/php-http` supplies HPACK encoding/decoding. The existing `Connection`, `Request`, `RequestBody` and `ResponseWriter` API remains usable by OmniPHP handlers, with a separate HTTP/2 writer for frame output.
- **Backpressure**: Request DATA is queued within the advertised windows, and consumed bytes replenish both connection and stream receive credits. Response DATA waits on both peer windows. Stream reset cancels only that stream; connection closure cancels all active streams. Stream handlers and header blocks are bounded.
- **Lifecycle**: Request Fibers are owned and scheduled by the connection rather than using standalone `Async::spawn()` for every request: `Async::run()` retains spawned Futures until the root returns. This avoids retaining a completed Future for every HTTP/2 stream in a long-lived server. Optional `streamFiberPoolSize` retains only request-free idle Fibers, capped per connection; closing the connection terminates the idle pool. Pooling defaults to off because some application resources rely on Fiber destruction for cleanup. Applications that enable it must clear Fiber-local request state explicitly.
- **Hot path**: Stateless HPACK blocks for common JSON responses are cached by content length (bounded per connection). HEADERS and DATA are written together when the response fits the peer windows and a single DATA frame, with a flow-controlled fallback for larger responses. Frame reads use bounded read-ahead to share socket reads between the header and payload; request-body queues and stream output mutexes are allocated only when needed. With an HPACK decoder that exposes `lastBlockIsReusable()`, the connection also retains one validated, bodyless GET/HEAD metadata tuple. Reuse requires exact equality of decoded fields, not compressed bytes, and the decoder excludes dynamic table mutations, never-indexed blocks, sensitive/custom headers and oversized or query-bearing blocks. Request objects and signals are never reused.
- **Scope**: Direct h2c prior knowledge and native TLS/ALPN. TLS is configured per listener, not implicitly detected on a plaintext port. HTTP/1.1 Upgrade to h2c, extended CONNECT/WebSocket and full graceful GOAWAY draining remain follow-up work.

## 3. Engineering Log

- **2026-12-07 (M0)**: Initialized repository following the MyPHP workflow (`README.md`, `AGENTS.md`, `docs/architecture.md`, `ROADMAP.md`), aligned with the `owner888/php-*` package family (`PHP >= 8.4`, `owner888/php-async ^1.0`, PHPUnit 11/12), and published `owner888/php-server` to GitHub (`3258f9f`).
- **2026-12-07 (M1)**: Implemented the Fiber-native HTTP/1.1 core (`ServerConfig`, `Connection`, `HttpParser`, `Request`, `RequestBody`, `ResponseWriter`, `HttpServer`) with 12 real-TCP loopback integration tests (69 assertions, `0.190s`).
  - **Lesson — Cancel loop watchers before `fclose()`**: `owner888/php-async`'s `Loop` (and OS `epoll`/`kqueue`) requires every readable/writable watcher on a stream to be cancelled *before* closing the underlying descriptor; otherwise the next tick raises `AsyncError: Reader watches a closed stream`. Both `Connection::close()` and `HttpServer::closeListeningSocket()` now cancel all watchers and settle pending awaits strictly prior to `fclose()`.
  - **Benchmark baseline (PHP 8.6.0 NTS, macOS kqueue, single worker)**: Keep-Alive JSON hit **62,101 req/s** (vs Workerman 5.2.4 Fiber's 89,308 req/s, where Workerman benefits from caching identical synthetic headers in `Http::input`), while 4 MB chunked streaming matched/edged out Workerman at **1.18 ms/req** vs **1.20 ms/req** with true kernel-level Fiber backpressure and zero heap send-buffer accumulation.
- **2026-12-07 (M2)**: Implemented full RFC 6455 WebSocket server support (`Opcode`, `Frame`, `WebSocketError`, `FrameCodec`, `Handshake`, `WebSocketConnection`, `ResponseWriter::upgrade()`), verified with 18 new unit/real-TCP/interop tests including `owner888/php-http` WebSocket client (`30 tests, 264 assertions`, `0.251s`).
  - **Design notes**:
    - Client-to-server XOR unmasking uses whole-string `str_repeat` + `^` bitwise XOR (C-level speed instead of per-byte PHP loops).
    - Full-duplex concurrent writes from multiple Fibers (e.g. background heartbeat Ping + outbound broadcast) are serialized by `Owner888\Async\Mutex`, preventing frame interleaving while retaining `Connection::write()` kernel backpressure.
    - `ResponseWriter::upgrade()` transfers connection ownership cleanly and disables HTTP Keep-Alive so `HttpServer` never attempts post-upgrade HTTP framing on the upgraded socket.
- **2026-12-07 (M3)**: Implemented multi-process Master/Worker supervision and CLI (`SupervisorConfig`, `PidFile`, `WorkerSupervisor`, `ServerCli`), verified with real multi-process, crash-respawn, zero-downtime rolling `reload`, and daemon CLI tests (`38 tests, 436 assertions`, `1.369s`).
  - **Lesson — Keep Master free of `Loop` and sockets**: Master never creates `Io\Poll` or binds the listening socket; each worker calls `Loop::reset()` and binds independently with `SO_REUSEPORT` after `pcntl_fork()`, avoiding kqueue/epoll cross-fork hazards and enabling zero-downtime rolling reload even with `workers: 1`.
  - **Lesson — Deterministic readiness handshake**: Workers notify Master via a private Unix `stream_socket_pair` (`READY:<pid>\n`) only after `listen()` succeeds, guaranteeing new-generation workers are accepting connections before old-generation workers receive `SIGTERM`.
- **2026-12-07 (M4)**: Integrated `owner888/php-server` into `omniphp/framework` (`v0.5.16`) via `FiberConnection`, `FiberKernel`, `FiberServer`, and `Application::fiberServerConfig()`, keeping existing Workerman handlers, `Router`, `Middleware`, `Context`, `StreamedResponse`, and `RequestLogger` 100% API-compatible.
  - **Lesson — Real downstream integration catches SemVer gaps**: Integrating into `omniphp` (which had `owner888/php-async` locked at `v1.0.0`) immediately exposed that `WebSocketConnection` depends on `Owner888\Async\Mutex` added in `v1.1.0`; fixed and released as `php-server v0.3.1` (`^1.1`).
- **2026-12-08 (Zero-Polling Signals, `v0.4.0`)**: Added native self-pipe `Loop::onSignal()` upstream in `owner888/php-async v1.2.0`, bumped `php-server` to `^1.2`, and removed the 50 ms watchdog polling loop from `WorkerSupervisor`. Idle workers now wake strictly on I/O or signal self-pipe events with 0 CPU wakeups.
- **2026-12-08 (M5, `v0.5.0`)**: Added multi-service orchestration (`ServiceDefinition`, `WorkerSupervisor::multi()`, `ServerCli::runMulti()`) and Workerman-grade process visibility (`ProcessDisplay` startup banners, OS process titles via `cli_set_process_title`, and `SIGUSR2`-refreshed atomic `.status.json` snapshots for live `status` tables). Verified with `43 tests, 531 assertions` (`1.847s`).
  - **Design note — Atomic snapshot via `SIGUSR2`**: Because Master holds authoritative state for all service groups, worker PIDs, generations, and draining states without touching `Loop`/sockets, `php server.php status` signals Master with `SIGUSR2`, Master atomically writes `<pidFile>.status.json` (temp file + `rename()`), and CLI renders `ProcessDisplay::formatStatusTable()`. Daemon `start -d` waits for both the PID file and initial `.status.json` before returning, guaranteeing all workers across all services have passed their readiness handshake.
- **2026-12-08 (`v0.6.0`, `onPing` + Generic `TcpServer`)**: Added symmetric `WebSocketConnection::onPing()` control-frame hook (with optional auto-Pong suppression when returning `false`, complementing existing `onPong()`), plus Fiber-native `TcpServer` and `ServiceDefinition::tcp()` for custom binary/line TCP protocols (e.g. MQTT brokers) with `SO_REUSEPORT`, `maxConnections`, and graceful `AbortSignal` shutdown draining (`47 tests, 566 assertions`, `1.831s`).
