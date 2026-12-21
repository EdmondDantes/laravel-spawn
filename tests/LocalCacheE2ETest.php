<?php

namespace Spawn\Laravel\Tests;

use PHPUnit\Framework\TestCase;

/**
 * Drives {@see tests/e2e/run_local_cache.php}: two workers whose `local` cache stores invalidate
 * each other, reloaded with SIGHUP and stopped with SIGTERM.
 */
class LocalCacheE2ETest extends TestCase
{
    public function test_workers_invalidate_each_other_and_stop_cleanly(): void
    {
        if (!class_exists(\TrueAsync\HttpServer::class)) {
            $this->markTestSkipped('The true_async_server extension is not loaded.');
        }

        if (!class_exists(\Redis::class) || !($fp = @stream_socket_client('tcp://127.0.0.1:6379', $errno, $error, 1))) {
            $this->markTestSkipped('No Redis server at 127.0.0.1:6379.');
        }

        fclose($fp);

        $runner = __DIR__ . '/e2e/run_local_cache.php';

        exec(escapeshellarg(PHP_BINARY) . ' ' . escapeshellarg($runner) . ' 2>&1', $lines, $code);
        $output = implode("\n", $lines);

        $this->assertSame(0, $code, "e2e runner exited non-zero:\n{$output}");
        $this->assertStringContainsString('0 failed', $output, $output);
    }
}
