<?php

declare(strict_types=1);

namespace Owner888\Server\Test\Process;

use InvalidArgumentException;
use Owner888\Server\Process\ProcessDisplay;
use Owner888\Server\Process\ServiceDefinition;
use Owner888\Server\ServerConfig;
use PHPUnit\Framework\TestCase;

final class ProcessDisplayAndServiceTest extends TestCase
{
    public function testServiceDefinitionHttpAutoEnablesReusePortAndFormatsListen(): void
    {
        $svc = ServiceDefinition::http(
            name: 'AI-HTTP-Server',
            server: new ServerConfig(host: '0.0.0.0', port: 9527, reusePort: false, http2: true, maxConcurrentStreams: 32),
            handler: static fn () => null,
            count: 4,
        );

        self::assertSame('AI-HTTP-Server', $svc->name);
        self::assertSame(4, $svc->count);
        self::assertNotNull($svc->server);
        self::assertTrue($svc->server->reusePort);
        self::assertTrue($svc->server->http2);
        self::assertSame(32, $svc->server->maxConcurrentStreams);
        self::assertSame('http://0.0.0.0:9527', $svc->listenDisplay());
    }

    public function testServiceDefinitionWorkerAndValidation(): void
    {
        $worker = ServiceDefinition::worker(
            name: 'Queue-Consumer',
            runner: static fn () => null,
            count: 2,
        );
        self::assertSame('none', $worker->listenDisplay());
        self::assertSame('worker', $worker->protocol);

        $this->expectException(InvalidArgumentException::class);
        new ServiceDefinition(name: 'invalid', count: 1);
    }

    public function testStartupBannerAndStatusTableFormatting(): void
    {
        $services = [
            ServiceDefinition::http('AI-HTTP-Server', new ServerConfig('0.0.0.0', 9527), static fn () => null, 4),
            ServiceDefinition::http('IM-Chat-WS', new ServerConfig('0.0.0.0', 9523), static fn () => null, 1, 'ws'),
            ServiceDefinition::worker('Queue-Worker', static fn () => null, 2),
        ];

        $banner = ProcessDisplay::formatStartupBanner('server.php', false, $services, 'io-poll/kqueue');
        self::assertStringContainsString('php-server[server.php] start in DEBUG mode', $banner);
        self::assertStringContainsString('PHP-SERVER', $banner);
        self::assertStringContainsString('AI-HTTP-Server', $banner);
        self::assertStringContainsString('http://0.0.0.0:9527', $banner);
        self::assertStringContainsString('IM-Chat-WS', $banner);
        self::assertStringContainsString('ws://0.0.0.0:9523', $banner);
        self::assertStringContainsString('Queue-Worker', $banner);
        self::assertStringContainsString('[OK]', $banner);

        $daemonBanner = ProcessDisplay::formatStartupBanner('server.php', true, $services);
        self::assertStringContainsString('start in DAEMON mode', $daemonBanner);
        self::assertStringContainsString('php server.php stop', $daemonBanner);

        $status = ProcessDisplay::formatStatusTable([
            'master_pid' => 12345,
            'started_at' => time() - 75,
            'event_loop' => 'io-poll/kqueue',
            'generation' => 2,
            'workers' => [
                [
                    'pid' => 12346,
                    'service' => 'AI-HTTP-Server',
                    'index' => 0,
                    'generation' => 2,
                    'protocol' => 'http',
                    'listen' => 'http://0.0.0.0:9527',
                    'state' => 'RUNNING',
                ],
                [
                    'pid' => 12347,
                    'service' => 'Queue-Worker',
                    'index' => 0,
                    'generation' => 2,
                    'protocol' => 'worker',
                    'listen' => 'none',
                    'state' => 'RUNNING',
                ],
            ],
        ]);

        self::assertStringContainsString('Master PID: 12345', $status);
        self::assertStringContainsString('Active Workers: 2', $status);
        self::assertStringContainsString('12346', $status);
        self::assertStringContainsString('AI-HTTP-Server', $status);
        self::assertStringContainsString('RUNNING', $status);
    }
}
