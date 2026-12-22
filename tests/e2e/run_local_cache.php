<?php

/**
 * Local cache end-to-end runner: `artisan async:serve` with two workers and one `local` cache.
 *
 * Checks that what one worker writes, counts and forgets the other one sees, that a reload
 * empties the cache, whose new workers share it as well, and that the server stops.
 *
 * Exits 0 if all checks pass, 1 otherwise. Run directly, or via LocalCacheE2ETest.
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

$process = proc_open(
    [PHP_BINARY, "{$bench}/artisan", 'async:serve', '--host=127.0.0.1', "--port={$port}", '--workers=2'],
    [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
    $pipes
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
 * Ask until two workers have answered.
 *
 * @param  list<string>  $except  workers not to count
 * @return array<string, mixed>  the last answer of each
 */
$fromBoth = static function (string $path, array $except = []) use ($get): array {
    $seen = [];
    $deadline = microtime(true) + 10;

    do {
        $answer = $get($path);
        if ($answer !== null && !in_array($answer['worker'], $except, true)) {
            $seen[$answer['worker']] = $answer['value'];
        }
    } while (count($seen) < 2 && microtime(true) < $deadline);

    return $seen;
};
$both = static fn (array $seen, mixed $value): bool => count($seen) === 2 && array_unique($seen, SORT_REGULAR) === [array_key_first($seen) => $value];

$up = false;
for ($i = 0; $i < 100 && !$up; $i++) {
    $up = $get('/local-cache/get') !== null;
    usleep(50_000);
}
$check('the server answers', $up);

$check('the command that starts the server has a cache of its own', ($get('/local-cache/booted') ?? ['value' => 'no answer'])['value'] === null);

$get('/local-cache/put?value=one');
$seen = $fromBoth('/local-cache/get');
$check('both workers read what one wrote', $both($seen, 'one'), $seen);
$workers = array_keys($seen);

// Twice, so that both have the value as built when it changes.
$fromBoth('/local-cache/get');
$get('/local-cache/put?value=two');
$seen = $fromBoth('/local-cache/get');
$check('both workers read what replaced it', $both($seen, 'two'), $seen);

$get('/local-cache/forget');
$seen = $fromBoth('/local-cache/get');
$check('a forget() on one worker is one on both', $both($seen, null), $seen);

$counts = [];
for ($i = 0; $i < 20; $i++) {
    $counts[] = $get('/local-cache/count')['value'] ?? null;
}
$check('the workers count together', $counts === range(1, 20), $counts);

// One worker is idle and leaves at once. The other one has a request that stores after that, and both store as they leave.
$fromBoth('/local-cache/linger');
$late = stream_socket_client("tcp://127.0.0.1:{$port}");
fwrite($late, "GET /local-cache/late HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
for ($i = 0; $i < 100 && ($get('/local-cache/get')['value'] ?? null) !== 'old'; $i++) {
    usleep(5_000);
}
proc_terminate($process, SIGHUP);

// Every answer of the new workers counts, not the last of each: one old value is one too many.
$new = $found = [];
$deadline = microtime(true) + 10;
do {
    $answer = $get('/local-cache/get');
    if ($answer !== null && !in_array($answer['worker'], $workers, true)) {
        $new[$answer['worker']] = true;
        $found[] = $answer['value'];
        $until ??= microtime(true) + 0.2;
    }
} while (microtime(true) < $deadline && (count($new) < 2 || microtime(true) < $until));
$check('a request under way at a reload is answered', str_contains((string) stream_get_contents($late), '200 OK'));
$check('a reload empties the cache', count($new) === 2 && array_filter($found) === [], [count($new), array_count_values(array_map(json_encode(...), $found))]);

$get('/local-cache/put?value=three');
$seen = $fromBoth('/local-cache/get', except: $workers);
$check('the new workers share it', $both($seen, 'three'), $seen);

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
$check('nothing went wrong on the way', !preg_match('/\[async\] cache|ERROR|Fatal|Warning/', $output), $output);

echo "\nE2E: {$pass} passed, {$fail} failed\n";
exit($fail === 0 ? 0 : 1);
