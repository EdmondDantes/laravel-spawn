<?php

namespace Spawn\Laravel\Tests;

use PHPUnit\Framework\TestCase;

/**
 * Drives {@see tests/e2e/run_local_cache.php}: two workers with one `local` cache, reloaded
 * with SIGHUP and stopped with SIGTERM.
 */
class LocalCacheE2ETest extends TestCase
{
    public function test_workers_share_the_cache(): void
    {
        if (!class_exists(\TrueAsync\HttpServer::class)) {
            $this->markTestSkipped('The true_async_server extension is not loaded.');
        }

        if (!\Spawn\Laravel\Cache\LocalTables::available()) {
            $this->markTestSkipped('This build of TrueAsync has no Async\\SharedTable.');
        }

        $runner = __DIR__ . '/e2e/run_local_cache.php';

        exec(escapeshellarg(PHP_BINARY) . ' ' . escapeshellarg($runner) . ' 2>&1', $lines, $code);
        $output = implode("\n", $lines);

        $this->assertSame(0, $code, "e2e runner exited non-zero:\n{$output}");
        $this->assertStringContainsString('0 failed', $output, $output);
    }
}
