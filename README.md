# owner888/php-server

Zero-baggage, **Fiber-native** pure-PHP asynchronous HTTP/1.1 & WebSocket server powered by [`owner888/php-async`](https://github.com/owner888/php-async) and PHP 8.6 native `Io\Poll` (`epoll` / `kqueue`). Opt-in native HTTP/2 supports multiplexed streams, cleartext prior knowledge and TLS ALPN on the same runtime.

## Vision

Modern PHP already has Fibers and native OS I/O polling (`Io\Poll` in PHP 8.6). Together with `owner888/php-async`, `owner888/php-http`, `owner888/php-mysql`, and `owner888/php-redis`, the entire client stack is already pure-PHP, coroutine-native, and callback-free.

`owner888/php-server` completes that stack on the server side:

- **Problem solved**: Traditional PHP long-running servers (e.g. Workerman's `TcpConnection`) were designed around pre-Fiber event callbacks (`onMessage` / `onClose` / `onBufferFull` / `onBufferDrain`). Streaming responses, backpressure, cancellation, and large-body proxies require brittle manual state machines.
- **Target users**:
  - [`omniphp/framework`](https://github.com/owner888/omniphp) as its next-generation Fiber-native runtime engine.
  - Standalone lightweight pure-PHP services (AI streaming gateways, MCP servers, internal proxies, webhook receivers, local tools) that want a single dependency without pulling in a full-stack framework.
- **Target platforms**: PHP 8.4+ (PHP 8.6+ recommended for native `Io\Poll` epoll/kqueue), Linux and macOS.

### Core Principles

1. **Fiber-native I/O**: Every connection runs in its own Fiber. `$writer->write($chunk)` suspends directly on socket writability — backpressure is built in, not bolted on.
2. **Streaming-first**: Both incoming `RequestBody` and outgoing `ResponseWriter` support PHP `Generator` / `iterable` streaming with constant memory footprint and immediate disconnect cancellation (`AbortSignal`).
3. **Minimal surface**: One core contract — `fn (Request $request, ResponseWriter $writer): void`.

### Non-Goals

- **Not a full-stack web framework**: No Router, ORM, DI container, Template Engine, or Queue (those live in `omniphp/framework`).
- **Not a public edge proxy**: HTTP/3, WAF and DDoS mitigation belong to Nginx/Caddy in front of `php-server`. Native TLS and HTTP/2 are available for direct connections.
- **No legacy PHP (< 8.4) or callback compatibility layers**.

## Native HTTP/2 (experimental)

Use `new ServerConfig(port: 8081, http2: true)` to enable HTTP/1.1 and HTTP/2 cleartext prior knowledge on the same listener. The HTTP/1.1-only listener remains the default. The same `Request` / `ResponseWriter` handler API serves JSON, request bodies, streaming, file downloads and SSE. HTTP/2 uses independent request Fibers and connection/stream flow control, with HPACK codecs supplied by `owner888/php-http`.

```bash
curl --http2-prior-knowledge http://127.0.0.1:8081/
```

`maxConcurrentStreams` limits simultaneous stream handlers per connection (default 100). `streamFiberPoolSize` optionally retains up to that many idle handler Fibers per connection (default 0). The default starts a fresh Fiber for every stream. Enable pooling only when the application explicitly clears Fiber-local state, including transactions, at request completion; Fiber identity is not a request identity in this mode. Each stream still receives its own request, response writer and cancellation signal.

HTTP/1.1 Upgrade to h2c and HTTP/2 extended CONNECT (WebSocket) are not supported; ordinary WebSocket upgrades still use HTTP/1.1. Full graceful GOAWAY draining and additional interoperability testing remain in progress.

### TLS and ALPN

Configure TLS explicitly on a listener. It supports TLS 1.2/1.3 and advertises `h2,http/1.1` when HTTP/2 is enabled. Clients negotiate the protocol with ALPN; clients without ALPN use HTTP/1.1. Each `Request` exposes the negotiated transport through `protocolVersion` and `scheme`.

```php
use Owner888\Server\ServerConfig;
use Owner888\Server\TlsConfig;

$config = new ServerConfig(
    port: 8443,
    http2: true,
    tls: new TlsConfig(
        certificate: '/path/to/fullchain.pem',
        privateKey: '/path/to/privkey.pem',
    ),
);
```

For a TLS listener, use `curl --http2 https://localhost:8443/` or `curl --http1.1 https://localhost:8443/` with a properly trusted certificate. Plaintext and TLS use separate listeners. The certificate configuration applies to `HttpServer`, not the generic `TcpServer`. HTTP/2 remains experimental; test interoperability and deployment behavior before using it as a public edge.

## Quick Start

```bash
composer require owner888/php-server
```

```php
<?php

declare(strict_types=1);

use Owner888\Async\Async;
use Owner888\Server\Http\HttpServer;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\ServerConfig;

Async::run(static function (): void {
    $server = new HttpServer(
        static function (Request $request, ResponseWriter $writer): void {
            if ($request->path === '/ws') {
                $ws = $writer->upgrade($request);
                foreach ($ws->messages() as $frame) {
                    $ws->sendText('echo: ' . $frame->payload);
                }
                return;
            }

            if ($request->path === '/stream') {
                $writer->stream((static function (): Generator {
                    for ($i = 1; $i <= 5; $i++) {
                        yield "chunk-{$i}\n";
                    }
                })(), 200, ['Content-Type' => 'text/plain; charset=utf-8']);
                return;
            }

            $writer->json([
                'method' => $request->method,
                'path'   => $request->path,
                'query'  => $request->query,
            ]);
        },
        new ServerConfig(host: '127.0.0.1', port: 9527),
    );

    $server->serve();
});
```

### Multi-Process Production CLI (`start [-d]` / `stop` / `reload` / `status`)

```php
<?php

declare(strict_types=1);

use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\Process\ServerCli;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\ServerConfig;

$config = new SupervisorConfig(
    server: new ServerConfig(host: '0.0.0.0', port: 9527, drainTimeout: 10.0),
    workers: 4,
    pidFile: __DIR__ . '/runtime/php-server.pid',
    logFile: __DIR__ . '/runtime/php-server.log',
);

exit(ServerCli::run(
    $argv,
    static function (Request $req, ResponseWriter $res): void {
        $res->json(['pid' => getmypid(), 'path' => $req->path]);
    },
    $config,
    onWorkerStart: static function (int $workerIndex): void {
        // Initialize per-worker DB / Redis pools here (never in Master before fork)
    },
));
```

```bash
php server.php start -d   # Start in daemon mode (prints Workerman-style service banner)
php server.php status     # Send SIGUSR2 to Master and print live GLOBAL/PROCESS STATUS table
php server.php reload     # Zero-downtime rolling reload across all services (SIGUSR1)
php server.php stop       # Graceful shutdown (SIGTERM)
```

### Multi-Service Orchestration (`ServerCli::runMulti`)

Host multiple HTTP/WebSocket ports and custom background workers under one Master process:

```php
<?php

declare(strict_types=1);

use Owner888\Async\AbortSignal;
use Owner888\Async\Async;
use Owner888\Server\Http\Request;
use Owner888\Server\Http\ResponseWriter;
use Owner888\Server\Process\ServerCli;
use Owner888\Server\Process\ServiceDefinition;
use Owner888\Server\Process\SupervisorConfig;
use Owner888\Server\ServerConfig;

$services = [
    ServiceDefinition::http(
        name: 'AI-HTTP-Server',
        server: new ServerConfig(host: '0.0.0.0', port: 9527),
        handler: static fn (Request $req, ResponseWriter $res) => $res->json(['service' => 'api']),
        count: 4,
    ),
    ServiceDefinition::http(
        name: 'IM-Chat-WS',
        server: new ServerConfig(host: '0.0.0.0', port: 9528),
        handler: static function (Request $req, ResponseWriter $res): void {
            $ws = $res->upgrade($req);
            foreach ($ws->messages() as $frame) {
                $ws->sendText($frame->payload);
            }
        },
        count: 2,
        protocol: 'ws',
    ),
    ServiceDefinition::worker(
        name: 'Queue-Worker',
        runner: static function (int $workerIndex, AbortSignal $signal): void {
            while (!$signal->aborted()) {
                Async::delay(1.0);
            }
        },
        count: 1,
    ),
];

exit(ServerCli::runMulti($argv, $services, new SupervisorConfig(
    pidFile: __DIR__ . '/runtime/php-server.pid',
    logFile: __DIR__ . '/runtime/php-server.log',
)));
```

## Development Workflow

This repository follows the MyPHP engineering workflow:

- `README.md` — Product vision, scope, non-goals, quick start
- `AGENTS.md` — Shared coding and verification rules for humans and AI agents
- `docs/architecture.md` — Technical architecture, decisions, trade-offs and engineering log
- `ROADMAP.md` — Ordered milestones, concrete tasks, acceptance gates and evidence

## Testing

```bash
composer validate --strict
composer test
```

## License

MIT
