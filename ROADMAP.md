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

## M3 — Multi-Process Master/Worker & Production CLI (`planned`)

### Tasks
- [ ] `WorkerSupervisor`: `pcntl_fork` N workers with `SO_REUSEPORT`, crash auto-respawn, zombie reaping.
- [ ] Signal handling (`SIGINT`/`SIGTERM` graceful drain, `SIGUSR1`/`SIGHUP` zero-downtime rolling `reload` draining active streams/WebSockets).
- [ ] Daemon & CLI helpers (`start [-d]`, `stop`, `reload`, `status`, PID file management).

### Acceptance Gate
- Multi-worker stress test with rolling `reload` drops zero in-flight requests.

---

## M4 — `omniphp/framework` Integration (`planned`)

### Tasks
- [ ] Provide adapter / native driver inside `omniphp/framework` backed by `owner888/php-server`.
- [ ] Keep `OmniPHP\Http\Context`, `Router`, and `StreamedResponse` API compatible for business apps (`smart-book`).
- [ ] Run end-to-end production-equivalent soak and benchmark comparison against Workerman.

### Acceptance Gate
- `omniphp/framework` test suite and `smart-book` feature tests pass on the `php-server` driver.
