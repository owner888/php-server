# Roadmap — `owner888/php-server`

Ordered milestones, concrete testable tasks, acceptance gates, and verified evidence.

---

## M0 — Repository & Engineering Baseline (`completed` upon push)

### Tasks
- [x] Initialize `owner888/php-server` directory, `composer.json`, `phpunit.xml.dist`, `LICENSE`, `.gitignore`, GitHub Actions CI.
- [x] Write `README.md` (Vision & Scope), `AGENTS.md` (Rules), `docs/architecture.md` (Architecture & Decisions), `ROADMAP.md` (Milestones).
- [ ] Publish repository to `https://github.com/owner888/php-server` via `gh`.

### Acceptance Gate
- `composer validate --strict` passes.
- Repository exists at `owner888/php-server` with initial commit pushed.

---

## M1 — Fiber-Native HTTP/1.1 Core Server (`in_progress`, target `v0.1.0`)

### Tasks
- [ ] `ServerConfig`: host, port, timeouts (`headerTimeout`, `bodyTimeout`, `writeTimeout`, `idleTimeout`), limits (`maxHeaderBytes`, `maxBodyBytes`, `maxConnections`), `backlog`, `reusePort`.
- [ ] `Connection`: non-blocking TCP connection wrapper over `owner888/php-async` `Loop::scheduler()` with Fiber-suspending `read()` / `write()` (native backpressure), buffered reader, peer address, `AbortSignal`, and clean `close()`.
- [ ] `Request` & `RequestBody` & `HttpParser`: strict HTTP/1.1 request parsing, query string & case-insensitive header lookup, `Content-Length` and `Transfer-Encoding: chunked` streaming `Generator` body, RFC 9112 smuggling & limit guards (`400`/`413`/`431`).
- [ ] `ResponseWriter`: `status()`, `header()`, `send()`, `text()`, `json()`, `write()` (auto chunked), `stream(iterable)` (with backpressure & early-exit cleanup), `sse(iterable)` (close-delimited with `X-Accel-Buffering: no`), `file()` (constant-memory chunked/fixed-length streaming with `Content-Length` & fast extension MIME table), `end()`.
- [ ] `HttpServer`: TCP listener (`stream_socket_server` + `SO_REUSEPORT` support), Fiber accept loop, Keep-Alive loop, error isolation (`500` on uncaught pre-header exceptions; safe close on mid-stream failure), graceful `stop()` draining active connections.
- [ ] Real TCP loopback test suite covering all protocol, streaming, backpressure, cancellation, file transfer, security limit, and graceful shutdown behaviors.
- [ ] Local benchmark comparing `php-server` vs Workerman 5.x (latency, throughput, memory).

### Acceptance Gate
- `composer validate --strict` passes.
- `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null` passes with zero warnings.
- `composer test` passes 100% including real TCP Keep-Alive, chunked request/response, SSE, backpressure, peer disconnect cancellation, large file streaming, and graceful shutdown tests.
- Evidence and benchmark numbers recorded below and in `docs/architecture.md`.

### Evidence
- _Pending M1 implementation and test run._

---

## M2 — WebSocket (RFC 6455) Server (`planned`)

### Tasks
- [ ] HTTP `Upgrade: websocket` handshake (`Sec-WebSocket-Accept`).
- [ ] RFC 6455 frame codec: text/binary frames, fragmented messages, client unmasking, Ping/Pong/Close control frames.
- [ ] Fiber-native `WebSocketConnection` (`receive(): ?Frame`, `send()`, `ping()`, `close()`) with backpressure and disconnect `AbortSignal`.
- [ ] Real loopback interoperability tests with `owner888/php-http`'s WebSocket client.

### Acceptance Gate
- Interop test suite against `owner888/php-http` WebSocket client passes including fragmentation, Ping/Pong, and graceful close.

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
