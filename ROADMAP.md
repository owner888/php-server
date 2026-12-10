# Roadmap — `owner888/php-server`

Ordered milestones, concrete testable tasks, acceptance gates, and verified evidence.

---

## M0 — Repository & Engineering Baseline (`completed`)

### Tasks
- [x] Initialize `owner888/php-server` directory, `composer.json`, `phpunit.xml.dist`, `LICENSE`, `.gitignore`, GitHub Actions CI.
- [x] Write `README.md` (Vision & Scope), `AGENTS.md` (Rules), `docs/architecture.md` (Architecture & Decisions), `ROADMAP.md` (Milestones).
- [x] Publish repository to `https://github.com/owner888/php-server` via `gh`.

### Acceptance Gate
- `composer validate --strict` passes.
- Repository exists at `owner888/php-server` with initial commit pushed (`3258f9f`).

---

## M1 — Fiber-Native HTTP/1.1 Core Server (`completed`, released as `v0.1.0`)

### Tasks
- [x] `ServerConfig`: host, port, timeouts (`headerTimeout`, `bodyTimeout`, `writeTimeout`, `idleTimeout`, `drainTimeout`), limits (`maxHeaderBytes`, `maxBodyBytes`, `maxConnections`), `backlog`, `reusePort`.
- [x] `Connection`: non-blocking TCP connection wrapper over `owner888/php-async` `Loop::scheduler()` with Fiber-suspending `read()` / `write()` (native backpressure), buffered reader, peer address, `AbortSignal`, and watcher-safe `close()`.
- [x] `Request` & `RequestBody` & `HttpParser`: strict HTTP/1.1 request parsing, query string & case-insensitive header lookup, `Content-Length` and `Transfer-Encoding: chunked` streaming `Generator` body, RFC 9112 smuggling & limit guards (`400`/`413`/`431`/`505`).
- [x] `ResponseWriter`: `status()`, `header()`, `addHeader()`, `send()`, `text()`, `json()`, `write()` (auto chunked), `stream(iterable)` (with backpressure & early-exit cleanup), `sse(iterable)` (close-delimited with `X-Accel-Buffering: no`), `file()` (constant-memory fixed `Content-Length` streaming & fast extension MIME table), `end()`.
- [x] `HttpServer`: TCP listener (`stream_socket_server` + `SO_REUSEPORT` support), Fiber accept loop, Keep-Alive loop, error isolation (`500` on uncaught pre-header exceptions; safe close on mid-stream failure), `maxConnections` 503 guard, graceful `stop()` draining active connections.
- [x] Real TCP loopback test suite covering all protocol, streaming, backpressure, cancellation, file transfer, security limit, concurrency, and graceful shutdown behaviors.
- [x] Local benchmark comparing `php-server` vs Workerman 5.2.4 (Fiber + Revolt).

### Acceptance Gate
- `composer validate --strict` passes.
- `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` passes with zero warnings.
- `composer test` passes 100% including real TCP Keep-Alive, chunked request/response, SSE, backpressure, peer disconnect cancellation, large file streaming, and graceful shutdown tests.
- Evidence and benchmark numbers recorded below and in `docs/architecture.md`.

### Evidence
- Environment: macOS (Darwin 27.0.0), PHP 8.6.0 NTS (JIT off), `owner888/php-async v1.1.0` (`Io\Poll\Context` / kqueue).
- Verification commands:
  - `composer validate --strict` → `./composer.json is valid`
  - `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` → exit `0`, zero warnings
  - `vendor/bin/phpunit --testdox` → **OK (12 tests, 69 assertions)** in `0.190s` (peak 18.00 MB), all over real loopback TCP sockets.
- Same-machine single-worker benchmark (`8` concurrent Keep-Alive clients × `500` JSON requests = `4000` req; `10` × `4 MB` chunked stream):
  - `owner888/php-server` (PHP 8.6 `Io\Poll` + Fiber): **62,101 req/s** (`0.064s`) | 4 MB stream: **1.18 ms/req**
  - `Workerman 5.2.4` (Fiber + Revolt `IoPollDriver`, bare `onMessage`): **89,308 req/s** (`0.045s`) | 4 MB stream: **1.20 ms/req**
  - Limitations: single-worker loopback only; Workerman caches identical raw request headers across synthetic repeats (`Http::input` static cache), whereas `php-server` parses every request freshly and still calls `set_error_handler` per stream syscall (candidate hot-path optimization for a future minor release).

---

## M2 — WebSocket (RFC 6455) Server (`completed`, released as `v0.2.0`)

### Tasks
- [x] HTTP `Upgrade: websocket` handshake (`Handshake`: RFC 6455 §4.2 validation, `Sec-WebSocket-Accept`, subprotocol negotiation, `426 Upgrade Required` on unsupported versions).
- [x] RFC 6455 frame codec (`Opcode`, `Frame`, `WebSocketError`, `FrameCodec`): text/binary frames, 7/16/64-bit lengths, whole-string XOR unmasking, RSV/control-frame/size validation (`1002` / `1009`).
- [x] Fiber-native `WebSocketConnection` + `ResponseWriter::upgrade()`: fragmented message reassembly, interleaved Ping → automatic Pong, UTF-8 text validation (`1007`), `Mutex`-serialized full-duplex writes with kernel backpressure, `messages()` Generator, graceful Close handshake, and disconnect `AbortSignal` (`1006`).
- [x] Real loopback interoperability tests with `owner888/php-http`'s WebSocket client (`PhpHttpInteropTest`).

### Acceptance Gate
- Interop test suite against `owner888/php-http` WebSocket client passes including fragmentation, Ping/Pong, large >64 KB UTF-8 frames, and graceful close.

### Evidence
- Environment: macOS (Darwin 27.0.0), PHP 8.6.0 NTS, `owner888/php-async v1.1.0`, `owner888/php-http v1.1.0` (dev).
- Commits: `b2bad3c` (FrameCodec), `31a4ea5` (Handshake), `bc187d8` (WebSocketConnection + upgrade), `2e87df2` (php-http interop tests).
- Verification commands:
  - `composer validate --strict` → `./composer.json is valid`
  - `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` → exit `0`
  - `vendor/bin/phpunit --testdox` → **OK (30 tests, 264 assertions)** in `0.251s` (peak 18.00 MB).

---

## M3 — Multi-Process Master/Worker & Production CLI (`completed`, released as `v0.3.0`)

### Tasks
- [x] `SupervisorConfig` & `PidFile`: immutable supervisor config (always enables `SO_REUSEPORT` for rolling reloads), atomic PID file acquire/release with live-process guard.
- [x] `WorkerSupervisor`: `pcntl_fork` N workers with `SO_REUSEPORT` (master never opens listening socket or `Io\Poll` before fork), Unix socketpair readiness handshake, crash auto-respawn with backoff, and immediate zombie reaping.
- [x] Signal handling: `SIGINT`/`SIGTERM` graceful drain, `SIGUSR1`/`SIGHUP` zero-downtime rolling `reload` (spawns new generation to readiness first, then drains old generation with `drainTimeout` deadline fallback to `SIGKILL`).
- [x] `ServerCli`: production CLI runner supporting `start [-d]`, `stop`, `reload`, `restart [-d]`, and `status`.

### Acceptance Gate
- Multi-worker stress test with rolling `reload` drops zero in-flight requests.

### Evidence
- Environment: macOS (Darwin 27.0.0), PHP 8.6.0 NTS (`pcntl`, `posix`).
- Commits: `d17777e` (SupervisorConfig + PidFile), `f4d3a90` (WorkerSupervisor), `e789b14` (zero-downtime rolling reload), `03e68f2` (ServerCli).
- Verification commands:
  - `composer validate --strict` → `./composer.json is valid`
  - `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` → exit `0`
  - `vendor/bin/phpunit --testdox` → **OK (38 tests, 436 assertions)** in `1.369s` (peak 18.00 MB), including:
    - Multi-worker `SIGKILL` crash auto-respawn and zombie reaping.
    - Rolling `SIGUSR1` reload with concurrent 40/40 continuous requests (0 dropped) and in-flight streaming response drained cleanly.
    - Single-worker `SIGHUP` zero-downtime reload via `SO_REUSEPORT`.
    - Full CLI daemon lifecycle (`start -d` → `status` → duplicate-start rejection → real HTTP request → `reload` → `stop` → `status`).

---

## M4 — `omniphp/framework` Integration (`completed`, `omniphp/framework v0.5.16` + `php-server v0.3.1`)

### Tasks
- [x] Integrate `owner888/php-server` (`^0.3.1`) into `omniphp/framework` via `FiberConnection`, `FiberKernel`, `FiberServer`, and `Application::fiberServerConfig()`.
- [x] Keep `OmniPHP\Http\Context`, `Router`, `CorsMiddleware`, `ResponseMiddleware`, `StreamedResponse`, and `RequestLogger` 100% compatible without modifying business handlers.
- [x] Verify same-port HTTP + WebSocket coexistence, Keep-Alive, streaming responses, file downloads, error isolation, and multi-process daemon CLI lifecycle in `omniphp/framework`.

### Acceptance Gate
- `omniphp/framework` test suite passes end-to-end on the `php-server` driver alongside existing Workerman tests.

### Evidence
- `owner888/php-server` patch `v0.3.1` (`9cdddc7`): tightened `owner888/php-async` constraint to `^1.1` (caught during real OmniPHP WebSocket integration where `Mutex` requires `1.1.0+`).
- `omniphp/framework` commits (`v0.5.16`):
  - `bb8633d`: `FiberConnection` adapter bridging `Response`/`Chunk`/`ServerSentEvents`/`withFile()`.
  - `454f793`: `FiberKernel` bridging `Router`, `Middleware`, `StreamedResponse`, and `RequestLogger`.
  - `503bba7`: `FiberServer` (same-port HTTP + WebSocket + multi-process `ServerCli`) & `Application::fiberServerConfig()`.
- Verification in the OmniPHP repository:
  - `composer validate --strict` → `./composer.json is valid`
  - `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` → exit `0`
  - `vendor/bin/phpunit` → **OK (78 tests, 264 assertions, 2 skipped)** in `0.931s`, including real-TCP `FiberConnectionTest`, `FiberKernelTest`, and `FiberServerTest` (HTTP + `owner888/php-http` WebSocket + 2-worker daemon CLI `start -d`/`reload`/`stop`).
- Native refactor (`omniphp/framework v0.5.18` + `owner888/php-server v0.4.0` + `owner888/php-async v1.2.0`):
  - Eliminated 50 ms worker signal polling via upstream native self-pipe `Loop::onSignal()`.
  - Eliminated temporary `FiberConnection` & `toWorkermanRequest()` adapters in `omniphp/framework`; `Context`, `Router`, `StaticServer`, `RequestLogger`, `StreamedResponse`, and `CorsMiddleware` now operate natively on `Owner888\Server\Http\Request` & `ResponseWriter` (**77 tests, 265 assertions**).

---

## M5 — Multi-Service Supervisor & Workerman-Grade Process UI (`completed`, released as `v0.5.0`)

### Tasks
- [x] `ServiceDefinition`: immutable per-service specification (`ServiceDefinition::http()` for HTTP/WS with automatic `SO_REUSEPORT`, `ServiceDefinition::worker()` for custom long-running background/protocol workers with `AbortSignal`).
- [x] `ProcessDisplay`: Workerman-style startup summary banner (`PHP-SERVER` / `WORKERS`), live `status` table (`GLOBAL STATUS` / `PROCESS STATUS`), active event-loop detection (`io-poll/kqueue`, `io-poll/epoll`, `stream-select`), and warning-free `cli_set_process_title()`.
- [x] `WorkerSupervisor::multi()`: single Master supervising multiple named HTTP/WS and custom worker services, per-service targeted crash respawn, full-topology zero-downtime rolling `reload` (`SIGUSR1`/`SIGHUP`), OS process titles (`ps aux`), and atomic `.status.json` snapshots refreshed on lifecycle events and `SIGUSR2`.
- [x] `ServerCli::runMulti()`: multi-service CLI (`start [-d]`, `stop`, `reload`, `restart [-d]`, `status`) rendering the startup banner on `start` / `restart` and querying Master via `SIGUSR2` to display the live worker status table.

### Acceptance Gate
- Multi-service supervisor test passes with concurrent HTTP ports + custom `AbortSignal` background worker, isolated single-service crash respawn, `SIGUSR2` status refresh, and cross-service `SIGUSR1` rolling reload.
- Multi-service CLI test passes (`start -d` banner → `status` table → live HTTP/WS responses → `reload` generation bump → `stop` cleanup of `.pid` and `.status.json`).

### Evidence
- Environment: macOS (Darwin 27.0.0), PHP 8.6.0 NTS (`Io\Poll\Context` / kqueue, `pcntl`, `posix`).
- Commits: `c00d3a9` (`ServiceDefinition` + `ProcessDisplay`), `e08f9bb` (`WorkerSupervisor::multi()` + process titles + `SIGUSR2` snapshots), `02bab47` (`ServerCli::runMulti()` + banner & live status table).
- Verification commands:
  - `composer validate --strict` → `./composer.json is valid`
  - `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` → exit `0`
  - `vendor/bin/phpunit --testdox` → **OK (43 tests, 531 assertions)** in `1.847s` (peak 18.00 MB).

---

## M6 — Generic `TcpServer` & Symmetric WebSocket Control Hooks (`completed`, released as `v0.6.0`)

### Tasks
- [x] `WebSocketConnection::onPing()`: symmetric control-frame hook complementing `onPong()`, allowing heartbeat observation while keeping automatic RFC 6455 Pong (or returning `false` to customize Pong).
- [x] `TcpServer` + `ServiceDefinition::tcp()`: Fiber-native generic TCP server (`SO_REUSEPORT`, `maxConnections`, per-connection Fiber, `AbortSignal` graceful drain) managed seamlessly by `WorkerSupervisor::multi()`.

### Evidence
- Commits: `0fecc62` (`onPing`), `bb305cd` (`TcpServer` + `ServiceDefinition::tcp()`).
- Verification: `composer validate --strict`, `php -l`, `vendor/bin/phpunit` → **OK (47 tests, 566 assertions)** in `1.831s`.

---

## M7 — Native HTTP/2 and TLS transport (`in progress`)

- [x] Cleartext HTTP/2 prior-knowledge detection on the same listener as HTTP/1.1; existing HTTP/1.1-only mode remains the default.
- [x] Native non-blocking TLS 1.2/1.3 handshake and ALPN negotiation, including HTTP/1.1 fallback.
- [x] Reuse the `php-http` HPACK codecs and the shared Fiber scheduler. One reader per connection, independent stream handlers and serialized writes.
- [x] Bound stream concurrency and header/body sizes; implement connection and stream flow control, cancellation, SETTINGS/PING and stream termination.
- [x] Preserve the existing request/response handler API for ordinary HTTP and streaming responses; verify with real loopback clients.
- [x] Bound read-only HPACK and validated bodyless request metadata reuse, plus an opt-in idle handler Fiber pool for applications with explicit request-state cleanup.
- [x] Document the supported subset and limitations. HTTP/1.1 Upgrade, extended CONNECT and full graceful GOAWAY draining are follow-up work.
- [ ] Expanded interoperability and performance comparison across HTTP/2 clients and platforms.

### Acceptance gate

Targeted loopback HTTP/2 tests for concurrent streams, request/response body flow control, streaming and HTTP/1.1 regression tests; `composer validate --strict` and PHP syntax checks must pass. HTTP/2 support remains opt-in until broader interoperability coverage is available.

### Verification evidence

- `composer test` (full PHPUnit suite including HTTP/2, HTTP/1.1, WebSocket, TCP, and multi-process supervisor tests) → **61 tests, 761 assertions** in `2.158s` (zero warnings, zero errors). Coverage includes fragmented cleartext prefaces, TLS ALPN with HTTP/1.1 fallback, TLS configuration cloning, multiplexing, streaming, distinct default Fibers and optional reusable Fibers with fresh request state.
- The shared php-http HPACK and HTTP/2 client tests → **33 tests, 102 assertions**; HTTP/2 server tests also passed with the updated decoder.
- `composer validate --strict` and PHP syntax checks passed. Real curl clients verified HTTP/1.1 and HTTP/2 over the same TLS listener with a trusted test certificate; an OmniPHP database endpoint also returned HTTP/2 200.
- An OmniPHP v0.7.6 benchmark application using the local HTTP/2 implementation returned valid HTTP/2 responses for all five workload endpoints. A local oha fixed-request check (`--http2 -n 100000 -c 4 -p 16`) returned 100,000 HTTP 200 responses with no errors, approximately 114,829 requests/sec on Apple M5/PHP 8.6 JIT. The corresponding local HTTP/1.1 fixed-request checks returned 140,546 requests/sec with php-server v0.7.5 and 138,559 requests/sec with the updated implementation (`-n 100000 -c 64`, both zero errors). These are short implementation verification runs, not a statistical regression analysis or cross-framework performance comparison.
- After the decoder, request metadata and handler Fiber optimizations, an OmniPHP HTTP/2 loopback run with `streamFiberPoolSize=16`, four connections and 16 concurrent streams per connection returned 1,742,781 HTTP 200 responses with no errors in a six-second measurement (290,307 RPS). Pooling remains opt-in for handlers with explicit Fiber-local cleanup.
