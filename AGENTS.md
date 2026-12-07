# AGENTS.md — `owner888/php-server`

Shared implementation and verification rules for humans and AI agents working on `owner888/php-server`.

## 1. Workflow Discipline

Follow the delivery loop:
`Vision (README.md)` → `Architecture (docs/architecture.md)` → `Roadmap (ROADMAP.md)` → `Current Milestone` → `Implementation` → `Verification` → `Documentation` → `Release`.

- Do not invent undocumented scope outside the active milestone.
- **Commit per feature/task**: Make a small, clean, verified git commit as soon as each individual feature or task passes lint and tests — do not batch an entire milestone into one giant commit.
- **Upgrade owned foundations first (no workarounds)**: When an owned underlying library (`owner888/php-async`, `owner888/php-http`, `owner888/php-server`, `omniphp/framework`) lacks a capability, add the capability cleanly at the foundation layer and release it rather than stacking polling loops, duplicate code, or temporary adapter workarounds on top. Only keep a compatibility bridge when explicitly required for zero-downtime migration, and remove it as soon as the migration completes.
- Record every real architectural decision and solved pitfall in `docs/architecture.md`.
- Mark a milestone complete in `ROADMAP.md` only after its acceptance gate commands actually pass, with real command outputs recorded as evidence.

## 2. Runtime & Architecture Invariants

- **PHP 8.4+ strict baseline** (`declare(strict_types=1);` in every PHP file, full type declarations, constructor promotion, `readonly`, `match`, `#[\Override]`, typed constants).
- **Zero `@` error suppression**: Capture stream warnings explicitly when needed, or check preconditions explicitly.
- **No blocking I/O on the event loop**: Never call `sleep()`, `usleep()`, blocking `fread()`/`fwrite()` on network sockets, or synchronous `curl_exec()` inside server Fibers. All network waits must suspend on `Owner888\Async\Loop::scheduler()`.
- **Streaming & backpressure by default**: Never buffer unbounded request/response bodies in memory when streaming is possible. Backpressure must propagate directly to the producing Fiber.
- **Strict HTTP/1.1 framing safety**:
  - Reject ambiguous framing (`Content-Length` + `Transfer-Encoding` together, invalid/negative `Content-Length`, malformed request lines) with `400 Bad Request` and close the connection.
  - Never emit duplicate `Content-Length` headers or send `Transfer-Encoding: chunked` on `1xx` / `204` / `304` responses.
  - Never send chunked terminator `0\r\n\r\n` after a mid-stream failure; close the connection instead so clients detect truncation.
- **Clean cancellation**: Every accepted connection owns an `AbortController`; peer EOF/reset or server shutdown aborts it immediately so in-flight handlers and upstream calls stop promptly.

## 3. Verification Requirements

Before marking any task or milestone done:
1. `composer validate --strict`
2. `find src tests -name '*.php' -print0 | xargs -0 -n1 -P4 php -l > /dev/null`
3. `composer test` (must include real loopback TCP integration tests, not mocks alone)
