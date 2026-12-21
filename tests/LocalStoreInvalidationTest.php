<?php

namespace Spawn\Laravel\Tests;

use Illuminate\Cache\CacheServiceProvider;
use Illuminate\Config\Repository;
use Illuminate\Events\EventServiceProvider;
use Illuminate\Queue\Events\JobProcessing;
use Illuminate\Redis\RedisManager;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\Attributes\DataProvider;
use Spawn\Laravel\AsyncServiceProvider;
use Spawn\Laravel\Cache\InvalidationChannel;
use Spawn\Laravel\Cache\LocalStore;
use Spawn\Laravel\Foundation\AsyncApplication;
use Spawn\Laravel\Redis\AsyncPhpRedisConnector;

use function Async\delay;

/**
 * Two stores on one channel stand for two workers: each has its own memory, its own connections
 * and its own subscriber. Real threads and processes are LocalCacheE2ETest's.
 */
class LocalStoreInvalidationTest extends AsyncTestCase
{
    private string $channel;

    private \Redis $observer;

    private string $errorLog;

    private string $previousErrorLog;

    protected function setUp(): void
    {
        parent::setUp();

        if (! extension_loaded('redis') || ! method_exists(\Redis::class, 'getPool')) {
            $this->markTestSkipped('phpredis is not the TrueAsync build (no Redis::getPool()).');
        }

        $this->observer = new \Redis();

        try {
            $this->observer->connect('127.0.0.1', 6379, 1.0);
        } catch (\RedisException) {
            $this->markTestSkipped('No Redis server at 127.0.0.1:6379.');
        }

        $this->channel = 'spawn:test:'.bin2hex(random_bytes(6));
        $this->errorLog = tempnam(sys_get_temp_dir(), 'spawn-local-cache');
        $this->previousErrorLog = (string) ini_set('error_log', $this->errorLog);
    }

    protected function tearDown(): void
    {
        if (isset($this->errorLog)) {
            ini_set('error_log', $this->previousErrorLog);
            unlink($this->errorLog);
        }

        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);

        // See RedisPoolTest::tearDown().
        gc_collect_cycles();

        parent::tearDown();
    }

    /**
     * @param  array<string, mixed>  $connection
     * @param  array<string, mixed>  $options
     */
    private function redis(array $connection = [], array $options = [], bool $pooled = true): RedisManager
    {
        $manager = new RedisManager(new AsyncApplication(sys_get_temp_dir()), 'phpredis', [
            'default' => $connection + ['host' => '127.0.0.1', 'port' => 6379, 'timeout' => 1.0],
            'options' => $options,
        ]);

        if ($pooled) {
            $manager->extend('phpredis', fn () => new AsyncPhpRedisConnector([
                'enabled' => true, 'min' => 0, 'max' => 4, 'mux' => 0,
            ]));
        }

        return $manager;
    }

    private function store(?RedisManager $redis = null, bool $listens = true, ?\Closure $resolve = null): LocalStore
    {
        $redis ??= $this->redis();

        return new LocalStore(channel: new InvalidationChannel(
            $resolve ?? static fn () => $redis,
            'default',
            $this->channel,
            static fn (): bool => $listens,
        ));
    }

    /** A store whose subscriber receives. */
    private function listeningStore(?RedisManager $redis = null, ?\Closure $resolve = null): LocalStore
    {
        $store = $this->store($redis, resolve: $resolve);
        $store->put('first', 1, 60);
        $this->waitFor(fn () => $store->get('first') === null, 'the subscription did not start');

        return $store;
    }

    private function waitFor(\Closure $condition, string $message, float $seconds = 5.0): void
    {
        $deadline = microtime(true) + $seconds;

        while (! $condition()) {
            if (microtime(true) > $deadline) {
                $this->fail($message.': '.file_get_contents($this->errorLog));
            }

            delay(5);
        }

        $this->addToAssertionCount(1);
    }

    private function subscribers(): int
    {
        $channels = $this->observer->pubsub('channels', '*'.$this->channel);

        return $channels === [] ? 0 : (int) array_sum($this->observer->pubsub('numsub', $channels));
    }

    /** @return list<string>  the ids of the server's links that hold a subscription */
    private function subscribedLinks(): array
    {
        preg_match_all('/^id=(\d+)/m', $this->observer->rawCommand('CLIENT', 'LIST', 'TYPE', 'pubsub'), $links);

        return $links[1];
    }

    public function test_forget_reaches_the_other_worker_and_takes_the_one_key(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];

        // Bytes that are no text, and names that could be taken for a message of another kind.
        foreach (["bin\0\xff", 'a', 'k', 'p', 'flush', '*', '17'] as $key) {
            $b->put($key, 'v', 60);
            $b->put('kept', 'v', 60);

            $this->assertTrue($a->forget($key), 'whether another worker had the key is not known');
            $this->waitFor(fn () => $b->get($key) === null, "'{$key}' was kept");
            $this->assertSame('v', $b->get('kept'), "forgetting '{$key}' took another key");
        }
    }

    public function test_flush_reaches_the_other_worker(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];
        $b->put('x', 1, 60);
        $b->put('y', 1, 60);

        $a->flush();

        $this->waitFor(fn () => $b->many(['x', 'y']) === ['x' => null, 'y' => null], 'the flush did not arrive');
    }

    public function test_a_worker_is_not_invalidated_by_its_own_message(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];
        $b->put('k', 'old', 60);

        $a->forget('k');
        $a->put('k', 'new', 60);

        $this->waitFor(fn () => $b->get('k') === null, 'the message did not arrive');
        delay(50);
        $this->assertSame('new', $a->get('k'));
    }

    public function test_writes_stay_in_their_worker(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];
        $b->put('k', 'b', 60);

        $a->put('k', 'a', 60);
        $a->increment('n');
        $a->touch('k', 120);
        delay(50);

        $this->assertSame(['k' => 'b', 'n' => null], $b->many(['k', 'n']));
    }

    /** The connection's prefix goes on the channel at both ends, its serializer on neither. */
    public function test_a_prefix_and_a_serializer_change_nothing(): void
    {
        $settings = ['prefix' => 'app:', 'serializer' => \Redis::SERIALIZER_PHP];
        [$a, $b] = [
            $this->listeningStore($this->redis(options: $settings)),
            $this->listeningStore($this->redis(options: $settings)),
        ];
        $b->put('k', 1, 60);

        $a->forget('k');

        $this->waitFor(fn () => $b->get('k') === null, 'the message did not arrive');
    }

    public function test_it_works_without_the_redis_pool(): void
    {
        [$a, $b] = [
            $this->listeningStore($this->redis(pooled: false)),
            $this->listeningStore($this->redis(pooled: false)),
        ];
        $b->put('k', 1, 60);

        $a->forget('k');

        $this->waitFor(fn () => $b->get('k') === null, 'the message did not arrive');
    }

    public function test_a_stale_value_is_refused_after_another_workers_invalidation(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];

        $results = $this->runParallel([
            'fills' => function () use ($b) {
                $b->get('k');
                delay(100);

                return $b->put('k', 'old', 60);
            },
            'updates' => function () use ($a) {
                delay(10);
                $a->forget('k');
            },
        ]);

        $this->assertFalse($results['fills']);
        $this->assertNull($b->get('k'));
    }

    /** What was sent while the link was down is lost, so the store is emptied when it is back. */
    public function test_a_lost_link_is_restored_and_the_store_emptied(): void
    {
        $others = $this->subscribedLinks();
        [$a, $b] = [$this->store(listens: false), $this->listeningStore()];
        $b->put('lost', 1, 60);

        foreach (array_diff($this->subscribedLinks(), $others) as $link) {
            $this->observer->rawCommand('CLIENT', 'KILL', 'ID', $link);
        }

        $a->forget('lost');

        $this->waitFor(fn () => $b->get('lost') === null, 'the store kept what it was not told about');

        $b->put('k', 1, 60);
        $a->forget('k');
        $this->waitFor(fn () => $b->get('k') === null, 'the new subscription does not receive');

        $log = file_get_contents($this->errorLog);
        $this->assertSame(1, substr_count($log, 'is interrupted'), $log);
        $this->assertSame(1, substr_count($log, 'is received again'), $log);
    }

    public function test_the_store_works_while_redis_is_down(): void
    {
        $store = $this->store($this->redis(['port' => 1]));

        for ($i = 0; $i < 5; $i++) {
            $this->assertTrue($store->put('k', $i, 60));
            $this->assertSame($i, $store->get('k'));
            $this->assertTrue($store->forget('k'));
            $this->assertNull($store->get('k'));
            $this->assertTrue($store->flush());
            delay(20);
        }

        $log = file_get_contents($this->errorLog);
        $this->assertSame(1, substr_count($log, 'is interrupted'), $log);
    }

    /** The others were never told, so the first message that gets through tells them to drop everything. */
    public function test_a_message_redis_did_not_take_is_made_up_for(): void
    {
        $down = $this->redis(['port' => 1]);
        $up = $this->redis();
        $redis = $down;

        $b = $this->listeningStore();
        $a = $this->store(listens: false, resolve: static function () use (&$redis) {
            return $redis;
        });
        $b->put('missed', 1, 60);

        $a->forget('missed');
        $redis = $up;
        $a->forget('paused');
        delay(50);
        $this->assertSame(1, $b->get('missed'), 'publishing was not paused after a failure');

        delay(1000);
        $a->forget('unrelated');
        $this->waitFor(fn () => $b->get('missed') === null, 'the missed message was not made up for');
    }

    /** With nothing more to say, a listening worker still pays what it owes. */
    public function test_a_listening_worker_makes_up_for_it_on_its_own(): void
    {
        $redis = $this->redis(['port' => 1]);
        $a = $this->store(resolve: static function () use (&$redis) {
            return $redis;
        });
        $b = $this->listeningStore();
        $b->put('missed', 1, 60);

        $a->forget('missed');
        $a->put('starts the subscriber', 1, 60);
        delay(20);
        $redis = $this->redis();

        $this->waitFor(fn () => $b->get('missed') === null, 'the missed message was not made up for');
    }

    public function test_the_subscriber_stops_with_its_store(): void
    {
        $store = $this->listeningStore();
        $this->assertSame(1, $this->subscribers());

        unset($store);

        $this->waitFor(fn () => $this->subscribers() === 0, 'the subscriber outlived its store', 2.0);
        $this->assertSame('', file_get_contents($this->errorLog), 'a stop was reported as an outage');
    }

    public function test_the_subscriber_outlives_the_request_that_started_it(): void
    {
        $store = $this->store();
        $this->inRequest(fn () => $store->put('first', 1, 60));
        $this->waitFor(fn () => $store->get('first') === null, 'the subscription did not start');

        $store->put('k', 1, 60);
        $this->store(listens: false)->forget('k');

        $this->waitFor(fn () => $store->get('k') === null, 'the message did not arrive');
        $this->assertSame(1, $this->subscribers());
    }

    /** Artisan and queue workers send and do not listen, so a queue worker starts each job empty. */
    public function test_outside_a_worker_it_sends_and_empties_itself_for_each_job(): void
    {
        $app = new AsyncApplication(sys_get_temp_dir());
        $app->instance('config', new Repository([
            'async' => ['scoped_services' => []],
            'cache' => ['default' => 'local', 'stores' => [
                'local' => ['driver' => 'local', 'pubsub' => true, 'channel' => $this->channel],
            ]],
        ]));
        $app->instance('redis', $this->redis());
        $app->register(EventServiceProvider::class);
        $app->register(CacheServiceProvider::class);
        $app->register(AsyncServiceProvider::class);

        $worker = $this->listeningStore();
        $worker->put('k', 1, 60);

        $cache = $app->make('cache')->store('local');
        $cache->put('k', 'cli', 60);
        $this->assertSame('cli', $cache->get('k'));
        delay(50);
        $this->assertSame(1, $this->subscribers(), 'a process that serves no requests subscribed');

        $app->make('events')->dispatch(new JobProcessing('sync', $this->createStub(\Illuminate\Contracts\Queue\Job::class)));
        $this->assertNull($cache->get('k'), 'a job read what an earlier one had left');

        $app->make('events')->dispatch(new JobProcessing('sync', $this->createStub(\Illuminate\Contracts\Queue\Job::class)));
        $this->assertTrue($cache->put('k', 'cli', 60), 'a job could not store what an earlier one had missed');

        $cache->forget('k');
        $this->waitFor(fn () => $worker->get('k') === null, 'the message did not arrive');
    }

    /** A client that disconnects cancels its request while the message is on its way. */
    public function test_a_cancelled_request_still_tells_the_others(): void
    {
        [$a, $b] = [$this->listeningStore(), $this->listeningStore()];

        for ($i = 0; $i < 20; $i++) {
            $b->put('k', 1, 60);
            $ranOn = false;

            $request = \Async\spawn(function () use ($a, &$ranOn): void {
                $a->forget('k');
                $ranOn = true;
            });

            \Async\suspend();
            $request->cancel();

            $this->waitFor(fn () => $b->get('k') === null, 'the message was lost with the request');
            $this->assertFalse($ranOn, 'the cancellation was swallowed');
        }
    }

    /** Boot has no request and no async mode, and a value it stored may be all the worker ever reads. */
    public function test_a_store_filled_at_boot_is_invalidated(): void
    {
        $serving = false;
        $redis = $this->redis();
        $store = new LocalStore(channel: new InvalidationChannel(
            static fn () => $redis,
            'default',
            $this->channel,
            static function () use (&$serving): bool {
                return $serving;
            },
        ));

        $store->put('settings', 'boot', 60);
        delay(50);
        $this->assertSame(0, $this->subscribers());

        $serving = true;
        $this->assertSame('boot', $store->get('settings'));
        $this->waitFor(fn () => $store->get('settings') === null, 'nobody listens for a store filled at boot');
    }

    public function test_a_process_that_exits_reports_a_message_that_failed(): void
    {
        $store = $this->store($this->redis(['port' => 1]), listens: false);

        $this->assertFalse($store->flush());
        $this->assertFalse($store->forget('k'));
    }

    /** A misconfigured name is found by the subscriber's coroutine, where it must not end the worker. */
    public function test_an_unknown_connection_leaves_the_worker_running(): void
    {
        $manager = new RedisManager(new AsyncApplication(sys_get_temp_dir()), 'phpredis', []);
        $store = $this->store($manager);

        $store->put('k', 1, 60);
        delay(50);

        $this->assertSame(1, $store->get('k'));
        $this->assertStringContainsString('not configured', file_get_contents($this->errorLog));
    }

    /** @return array<string, array{list<string>, string}> */
    public static function incompleteAcls(): array
    {
        return [
            'the private channel is not granted' => [['+subscribe', '+publish', '&{channel}'], 'is interrupted'],
            'publishing is not granted' => [['+subscribe', '&{channel}', '&{channel}:*'], 'does not receive its own messages'],
        ];
    }

    /** @param  list<string>  $rules */
    #[DataProvider('incompleteAcls')]
    public function test_an_acl_that_grants_too_little_is_reported(array $rules, string $report): void
    {
        $user = 'spawn-'.bin2hex(random_bytes(4));
        $this->observer->rawCommand('ACL', 'SETUSER', $user, 'on', '>secret', ...str_replace('{channel}', $this->channel, $rules));

        try {
            $store = $this->store($this->redis(['username' => $user, 'password' => 'secret']));
            $store->put('k', 1, 60);

            $this->waitFor(fn () => str_contains(file_get_contents($this->errorLog), $report), 'the log says nothing', 8.0);
            $this->assertSame(1, $store->get('k'));
        } finally {
            unset($store);
            $this->observer->rawCommand('ACL', 'DELUSER', $user);
        }
    }

    public function test_an_acl_user_with_both_channels_receives(): void
    {
        $user = 'spawn-'.bin2hex(random_bytes(4));
        $this->observer->rawCommand('ACL', 'SETUSER', $user, 'on', '>secret', '+subscribe', '+publish', '&'.$this->channel, '&'.$this->channel.':*');

        try {
            $a = $this->listeningStore($this->redis(['username' => $user, 'password' => 'secret']));
            $b = $this->listeningStore();
            $b->put('k', 1, 60);
            $a->forget('k');

            $this->waitFor(fn () => $b->get('k') === null, 'the message did not arrive');
        } finally {
            unset($a);
            $this->observer->rawCommand('ACL', 'DELUSER', $user);
        }
    }

    /** PHP waits 60 seconds for a host that does not answer, and the request with it. */
    public function test_the_wait_for_redis_is_limited_unless_the_connection_says_otherwise(): void
    {
        $limits = static fn (array $connection): array => (fn () => array_intersect_key(
            $this->config['default'],
            ['timeout' => 1, 'read_timeout' => 1],
        ))->call(
            (new \ReflectionMethod(\Spawn\Laravel\Cache\LocalStoreFactory::class, 'withTimeouts'))
                ->invoke(null, new RedisManager(new AsyncApplication(sys_get_temp_dir()), 'phpredis', ['default' => $connection]), 'default'),
        );

        $this->assertSame(['timeout' => 3.0, 'read_timeout' => 3.0], $limits(['host' => 'h']));
        $this->assertSame(['timeout' => 0.5, 'read_timeout' => 3.0], $limits(['host' => 'h', 'timeout' => 0.5]));
    }
}
