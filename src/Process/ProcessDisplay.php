<?php

declare(strict_types=1);

namespace Owner888\Server\Process;

/**
 * Workerman-grade terminal status/startup table renderer and OS process-title helper.
 */
final class ProcessDisplay
{
    public const string VERSION = '0.5.0';

    /**
     * Detect the active `owner888/php-async` I/O backend name for display.
     */
    public static function detectEventLoop(): string
    {
        if (\PHP_VERSION_ID >= 80600 && \PHP_OS_FAMILY !== 'Windows' && class_exists(\Io\Poll\Context::class)) {
            return match (\PHP_OS_FAMILY) {
                'Darwin', 'BSD' => 'io-poll/kqueue',
                'Linux' => 'io-poll/epoll',
                default => 'io-poll',
            };
        }

        return 'stream-select';
    }

    /**
     * Safely set the OS process title (`ps aux` visibility) without `@` error suppression.
     */
    public static function setProcessTitle(string $title): void
    {
        if (!function_exists('cli_set_process_title')) {
            return;
        }
        set_error_handler(static fn (): bool => true);
        try {
            cli_set_process_title($title);
        } finally {
            restore_error_handler();
        }
    }

    /**
     * Render a Workerman-style startup summary banner.
     *
     * @param list<ServiceDefinition> $services
     */
    public static function formatStartupBanner(
        string $script,
        bool $daemon,
        array $services,
        ?string $eventLoop = null,
    ): string {
        $mode = $daemon ? 'DAEMON' : 'DEBUG';
        $loop = $eventLoop ?? self::detectEventLoop();
        $user = self::currentUser();
        $jit = self::jitStatus();
        $os = PHP_OS . '/' . php_uname('r');

        $lines = [
            "php-server[{$script}] start in {$mode} mode",
            '--------------------------------------------- PHP-SERVER ---------------------------------------------',
            sprintf('php-server/%-12s PHP/%-25s %s', self::VERSION, PHP_VERSION . " ({$jit})", $os),
            '---------------------------------------------- WORKERS -----------------------------------------------',
            sprintf(
                '%-16s %-8s %-10s %-24s %-26s %-7s %s',
                'event-loop',
                'proto',
                'user',
                'worker',
                'listen',
                'count',
                'state',
            ),
        ];

        foreach ($services as $svc) {
            $lines[] = sprintf(
                '%-16s %-8s %-10s %-24s %-26s %-7d %s',
                $loop,
                $svc->protocol,
                $user,
                self::truncate($svc->name, 24),
                self::truncate($svc->listenDisplay(), 26),
                $svc->count,
                '[OK]',
            );
        }

        $lines[] = '------------------------------------------------------------------------------------------------------';
        $lines[] = $daemon
            ? "Input \"php {$script} stop\" to stop. Start success."
            : 'Press Ctrl+C to stop. Start success.';

        return implode("\n", $lines);
    }

    /**
     * Render a Workerman-style `status` process table from a master status snapshot.
     *
     * @param array{
     *   master_pid: int,
     *   started_at: int,
     *   event_loop: string,
     *   generation: int,
     *   workers: list<array{pid: int, service: string, index: int, generation: int, protocol: string, listen: string, state: string}>
     * } $snapshot
     */
    public static function formatStatusTable(array $snapshot): string
    {
        $uptime = max(0, time() - (int) $snapshot['started_at']);
        $uptimeStr = self::formatUptime($uptime);
        $workers = $snapshot['workers'];

        $lines = [
            '---------------------------------------- GLOBAL STATUS ----------------------------------------',
            sprintf(
                'Master PID: %-8d  Event-Loop: %-16s  Generation: %-4d  Uptime: %s',
                $snapshot['master_pid'],
                $snapshot['event_loop'],
                $snapshot['generation'],
                $uptimeStr,
            ),
            sprintf('Active Workers: %d', count($workers)),
            '--------------------------------------- PROCESS STATUS ----------------------------------------',
            sprintf(
                '%-8s %-24s %-6s %-8s %-26s %-6s %s',
                'pid',
                'worker',
                'idx',
                'proto',
                'listen',
                'gen',
                'state',
            ),
        ];

        foreach ($workers as $w) {
            $lines[] = sprintf(
                '%-8d %-24s #%-5d %-8s %-26s %-6d %s',
                $w['pid'],
                self::truncate($w['service'], 24),
                $w['index'],
                $w['protocol'],
                self::truncate($w['listen'], 26),
                $w['generation'],
                $w['state'],
            );
        }

        $lines[] = '-----------------------------------------------------------------------------------------------';

        return implode("\n", $lines);
    }

    private static function currentUser(): string
    {
        if (function_exists('posix_geteuid') && function_exists('posix_getpwuid')) {
            $info = posix_getpwuid(posix_geteuid());
            if (is_array($info) && isset($info['name'])) {
                return (string) $info['name'];
            }
        }
        return get_current_user() ?: 'unknown';
    }

    private static function jitStatus(): string
    {
        if (function_exists('opcache_get_status')) {
            $status = opcache_get_status(false);
            if (is_array($status) && !empty($status['jit']['enabled'])) {
                return 'JIT on';
            }
        }
        return 'JIT off';
    }

    private static function truncate(string $value, int $max): string
    {
        if (strlen($value) <= $max) {
            return $value;
        }
        return substr($value, 0, $max - 1) . '…';
    }

    private static function formatUptime(int $seconds): string
    {
        $days = intdiv($seconds, 86400);
        $hours = intdiv($seconds % 86400, 3600);
        $mins = intdiv($seconds % 3600, 60);
        $secs = $seconds % 60;

        if ($days > 0) {
            return "{$days}d {$hours}h {$mins}m {$secs}s";
        }
        if ($hours > 0) {
            return "{$hours}h {$mins}m {$secs}s";
        }
        if ($mins > 0) {
            return "{$mins}m {$secs}s";
        }
        return "{$secs}s";
    }
}
