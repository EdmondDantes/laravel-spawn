<?php

/**
 * Local cache end-to-end runner: `artisan async:serve` with two workers whose `local` cache
 * stores invalidate each other over Redis.
 *
 * Checks that each worker keeps its own value, that a forget() on one empties the other and that
 * one from a CLI process empties both, and that the subscriber's coroutine holds up neither a
 * reload nor a stop: a coroutine left waiting on Redis would keep its thread for a minute.
 *
 * Needs Redis on 127.0.0.1:6379. Exits 0 if all checks pass, 1 otherwise. Run directly, or via
 * LocalCacheE2ETest.
 */

$root   = dirname(__DIR__, 2);
$bench  = "{$root}/tests/bench";
$link   = "{$bench}/vendor";
$port   = 8415;

if (!file_exists($link)) {
    symlink('../../vendor', $link);
}

// A link left by a run that was killed is removed too; .gitignore keeps it out of commits.
register_shutdown_function(static function () use ($link): void {
    if (is_link($link) && readlink($link) === '../../vendor') {
        @unlink($link);
    }
});

$environment = [
    'LOCAL_CACHE_PUBSUB' => '1',
    'LOCAL_CACHE_CHANNEL' => 'spawn:test:'.bin2hex(random_bytes(6)),
    'REDIS_HOST' => '127.0.0.1',
] + getenv();

// How many subscribers Redis itself counts on the store's channel.
$subscribers = static function () use ($environment): int {
    $redis = new Redis();
    $redis->connect('127.0.0.1', 6379);

    // `database.redis.options.prefix` of the bench application goes in front of the channel.
    $channels = $redis->pubsub('channels', '*' . $environment['LOCAL_CACHE_CHANNEL']);

    return $channels === [] ? 0 : (int) array_sum($redis->pubsub('numsub', $channels));
};

$process = proc_open(
    [PHP_BINARY, "{$bench}/artisan", 'async:serve', '--host=127.0.0.1', "--port={$port}", '--workers=2'],
    [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
    $pipes,
    null,
    $environment
);
stream_set_blocking($pipes[1], false);
stream_set_blocking($pipes[2], false);

$pass = 0; $fail = 0;
$check = static function (string $name, bool $ok, mixed $seen = null) use (&$pass, &$fail): void {
    echo ($ok ? 'PASS' : 'FAIL') . " — {$name}" . ($ok ? '' : ' (seen: ' . json_encode($seen) . ')') . "\n";
    $ok ? $pass++ : $fail++;
};

// A connection per request, so that both workers get some.
$get = static function (string $path) use ($port): ?array {
    $context = stream_context_create(['http' => ['timeout' => 3, 'header' => 'Connection: close']]);
    $body = @file_get_contents("http://127.0.0.1:{$port}{$path}", false, $context);

    return $body === false ? null : json_decode($body, true);
};

/**
 * What each worker answers, once `$enough` accepts it or time is up. The value a worker without
 * one fills in is `$fill`.
 *
 * @return array<string, string>
 */
$values = static function (string $fill, callable $enough, float $seconds = 8.0) use ($get): array {
    $seen = [];
    $deadline = microtime(true) + $seconds;

    do {
        $answer = $get("/local-cache/remember?fill={$fill}");
        if ($answer !== null) {
            $seen[$answer['worker']] = $answer['value'];
        }
        usleep(20_000);
    } while (!$enough($seen) && microtime(true) < $deadline);

    return $seen;
};

$bothAre = static fn (string $value): Closure => static fn (array $seen): bool
    => count($seen) >= 2 && array_unique(array_values($seen)) === [$value];

$up = false;
for ($i = 0; $i < 100 && !$up; $i++) {
    $up = $get('/local-cache/remember?fill=boot') !== null;
    usleep(100_000);
}
$check('the server answers', $up);

// Every worker flushes when its subscription starts; let that happen before anything is asserted.
$values('boot', $bothAre('boot'));
usleep(1_000_000);

$seen = $values('one', static fn (array $seen): bool => count($seen) >= 2);
$check('both workers serve', count($seen) === 2, $seen);

$again = $values('two', static fn (array $seen): bool => count($seen) >= 2);
$check('each worker keeps its value', $again === array_replace($again, $seen), [$seen, $again]);

$get('/local-cache/forget');
$seen = $values('three', $bothAre('three'));
$check('a forget() on one worker empties the other', $bothAre('three')($seen), $seen);

$cli = proc_open(
    [PHP_BINARY, "{$bench}/artisan", 'cache:clear', 'local'],
    [1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $cliPipes, null, $environment
);
$startedAt = microtime(true);
$cliOutput = stream_get_contents($cliPipes[1]) . stream_get_contents($cliPipes[2]);
$cliCode = proc_close($cli);
$check('cache:clear exits 0 without waiting', $cliCode === 0 && microtime(true) - $startedAt < 10, $cliOutput);

$seen = $values('four', $bothAre('four'));
$check('cache:clear in another process empties both workers', $bothAre('four')($seen), $seen);

$before = array_keys($seen);
proc_terminate($process, SIGHUP);

// The new workers know nothing of the old one's value and fill in their own.
$renewed = [];
$deadline = microtime(true) + 15;
do {
    $answer = $get('/local-cache/remember?fill=five');
    if ($answer !== null && !in_array($answer['worker'], $before, true)) {
        $renewed[$answer['worker']] = $answer['value'];
    }
    usleep(20_000);
} while (count($renewed) < 2 && microtime(true) < $deadline);
$check('SIGHUP replaces both workers', count($renewed) === 2, $renewed);

$count = $subscribers();
$check('the replaced workers no longer listen', $count === 2, $count);

proc_terminate($process, SIGTERM);

// Read as it comes rather than to EOF: a server that does not stop must not hang the run.
$output = '';
$deadline = microtime(true) + 15;
do {
    usleep(100_000);
    $status = proc_get_status($process);
    $output .= stream_get_contents($pipes[1]) . stream_get_contents($pipes[2]);
} while ($status['running'] && microtime(true) < $deadline);

if ($status['running']) {
    proc_terminate($process, SIGKILL);
}

$check('SIGTERM stops the server with exit code 0', !$status['running'] && $status['exitcode'] === 0, [$status['exitcode'], $output]);
$count = $subscribers();
$check('nobody listens after the stop', $count === 0, $count);
$check('nothing went wrong on the way', !preg_match('/interrupted|ERROR|Fatal|Warning/', $output), $output);

echo "\nE2E: {$pass} passed, {$fail} failed\n";
exit($fail === 0 ? 0 : 1);
