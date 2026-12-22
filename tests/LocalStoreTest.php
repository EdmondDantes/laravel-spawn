<?php

namespace Spawn\Laravel\Tests;

use Illuminate\Cache\CacheServiceProvider;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Config\Repository;
use Illuminate\Events\EventServiceProvider;
use Illuminate\Filesystem\Filesystem;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\Attributes\DataProvider;
use Spawn\Laravel\AsyncServiceProvider;
use Spawn\Laravel\Cache\BoundedMap;
use Spawn\Laravel\Cache\LocalStore;
use Spawn\Laravel\Cache\LocalTables;
use Spawn\Laravel\Foundation\AsyncApplication;
use Spawn\Laravel\Foundation\WorkerBootstrap;

use function Async\await_all_or_fail;
use function Async\delay;
use function Async\spawn_thread;

/** Outside the class: a closure made in one needs it loaded, and loading is what this one does. */
function local_store_thread_bootloader(): \Closure
{
    $autoload = dirname(__DIR__).'/vendor/autoload.php';

    return static function () use ($autoload): void {
        require_once $autoload;
    };
}

/** Its worker leaves while it is serialized, as it may when that waits for something. */
class LeavesWhileSerialized
{
    public function __serialize(): array
    {
        (new \ReflectionProperty(LocalTables::class, 'left'))->setValue(null, true);

        return [];
    }
}

class LocalStoreTest extends AsyncTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        if (! LocalTables::available()) {
            $this->markTestSkipped('This build of TrueAsync has no Async\\SharedTable with eviction.');
        }
    }

    private static function store(int $maxItems = 100, int $maxBytes = 65536, int $maxLocks = 100, int $workerBytes = 4_194_304): LocalStore
    {
        return new LocalStore(LocalTables::make($maxItems, $maxBytes, $maxLocks), workerBytes: $workerBytes);
    }

    /**
     * Run a closure in threads of their own, as workers of a server that were given the same tables.
     *
     * @param  \Closure(LocalStore, int): mixed  $work
     * @return list<mixed>
     */
    private function inWorkers(int $workers, array $tables, \Closure $work): array
    {
        return await_all_or_fail(array_map(static fn (int $worker) => spawn_thread(
            static fn (): mixed => $work(new LocalStore($tables), $worker),
            bootloader: local_store_thread_bootloader(),
        ), range(1, $workers)));
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);

        parent::tearDown();
    }

    /**
     * @param  array<string, array<string, mixed>>  $stores
     * @param  (\Closure(AsyncApplication): void)|null  $beforeBoot
     */
    private function appWithStores(array $stores, bool $worker = true, ?\Closure $beforeBoot = null): AsyncApplication
    {
        $app = new AsyncApplication(sys_get_temp_dir());

        $app->instance('files', new Filesystem());
        $app->instance('env', 'testing');
        $app->instance('config', new Repository([
            'async' => ['scoped_services' => [], 'db_pool' => ['enabled' => false]],
            'cache' => ['default' => 'local', 'stores' => $stores],
        ]));

        Facade::setFacadeApplication($app);
        Facade::clearResolvedInstances();

        $app->register(EventServiceProvider::class);
        $app->register(CacheServiceProvider::class);

        if ($beforeBoot !== null) {
            $beforeBoot($app);
        }

        $app->register(AsyncServiceProvider::class);
        $app->boot();

        if ($worker) {
            WorkerBootstrap::run($app);
        }

        return $app;
    }

    public function test_requests_share_values(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);

        $results = $this->runParallel([
            'writes' => fn () => $app->make('cache')->store('local')->put('k', 'v', 60),
            'reads' => function () use ($app) {
                delay(20);

                return $app->make('cache')->store('local')->get('k');
            },
        ]);

        $this->assertTrue($results['writes']);
        $this->assertSame('v', $results['reads'], 'a concurrent request did not see the value');
        $this->assertSame(
            'v',
            $this->inRequest(fn () => $app->make('cache')->store('local')->get('k')),
            'a later request did not see the value',
        );
    }

    /** An application moves from Octane's table by naming the driver, its calls unchanged. */
    public function test_a_store_of_any_name_takes_the_driver(): void
    {
        $app = $this->appWithStores(['octane' => ['driver' => 'local', 'max_items' => 2]]);
        $cache = $app->make('cache')->store('octane');

        foreach (['a', 'b', 'c'] as $key) {
            $this->assertTrue($cache->put($key, $key, 60));
        }

        // Which of the first two goes is the table's choice, as neither was used.
        $this->assertCount(2, array_filter($cache->many(['a', 'b', 'c'])));
        $this->assertSame('c', $cache->get('c'));
    }

    public function test_an_applications_own_local_driver_is_kept(): void
    {
        $own = new \Illuminate\Cache\ArrayStore();

        $app = $this->appWithStores(['local' => ['driver' => 'local']], beforeBoot: function ($app) use ($own): void {
            $app->make('cache')->extend('local', fn () => new CacheRepository($own));
        });

        $this->assertSame($own, $app->make('cache')->store('local')->getStore());
    }

    public function test_it_works_outside_async_mode(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']], worker: false);
        $cache = $app->make('cache')->store('local');

        $this->assertSame('made', $cache->remember('k', 60, fn () => 'made'));
        $this->assertSame('made', $cache->remember('k', 60, fn () => 'made again'));
        $this->assertTrue($cache->forget('k'));
        $this->assertFalse($cache->forget('k'));
        $this->assertNull($cache->get('k'));
    }

    /** @return array<string, array{\Closure(LocalStore, string): mixed}> */
    public static function writes(): array
    {
        return [
            'put' => [fn (LocalStore $store, string $key) => $store->put($key, 1, 60)],
            'forever' => [fn (LocalStore $store, string $key) => $store->forever($key, 1)],
            'putMany' => [fn (LocalStore $store, string $key) => $store->putMany([$key => 1], 60)],
            'add' => [fn (LocalStore $store, string $key) => $store->add($key, 1, 60)],
            'increment' => [fn (LocalStore $store, string $key) => $store->increment($key)],
            'decrement' => [fn (LocalStore $store, string $key) => $store->decrement($key, -1)],
        ];
    }

    #[DataProvider('writes')]
    public function test_every_write_keeps_to_the_limit(\Closure $write): void
    {
        $store = self::store(maxItems: 3);

        foreach (range(1, 10) as $i) {
            $this->assertNotFalse($write($store, "key-{$i}"));
            $this->assertSame(1, $store->get("key-{$i}"), 'the newest item was given up');
        }

        $kept = array_filter($store->many(array_map(static fn (int $i): string => "key-{$i}", range(1, 10))));

        $this->assertCount(3, $kept);
    }

    /** @return array<string, array{\Closure(LocalStore): mixed}> */
    public static function uses(): array
    {
        return [
            'get' => [fn (LocalStore $store) => $store->get('old')],
            'a second get, from what the worker keeps' => [fn (LocalStore $store) => [$store->get('old'), $store->get('old')]],
            'put' => [fn (LocalStore $store) => $store->put('old', 1, 60)],
            'increment' => [fn (LocalStore $store) => $store->increment('old')],
        ];
    }

    /** Whatever counts as use keeps an item while others come and go; one that nobody asks for goes. */
    #[DataProvider('uses')]
    public function test_an_item_in_use_stays_and_an_idle_one_goes(\Closure $use): void
    {
        $store = self::store(maxItems: 100);
        $store->put('old', 1, 60);
        $store->put('idle', 1, 60);

        for ($i = 0; $i < 500; $i++) {
            $use($store);
            // As remember() stores. Among items that were all used just now, one of them has to go.
            $store->get("new-{$i}");
            $store->put("new-{$i}", 1, 60);
        }

        $this->assertNull($store->get('idle'));
        $this->assertNotNull($store->get('old'));
    }

    /** What is stored once, a flag or a token, must not go before the pages that could be made again. */
    public function test_an_item_stored_once_outlives_the_next_ones(): void
    {
        $store = self::store(maxItems: 1000);
        $fill = static function (string $key) use ($store): void {
            $store->get($key);
            $store->put($key, 1, 60);
        };
        array_map($fill, array_map(static fn (int $i): string => "first-{$i}", range(1, 3000)));
        $store->add('flag', 1, 60);
        $store->put('token', 1, 60);
        $store->increment('counter');
        array_map($fill, array_map(static fn (int $i): string => "then-{$i}", range(1, 300)));

        $this->assertSame(['flag' => 1, 'token' => 1, 'counter' => 1], $store->many(['flag', 'token', 'counter']));
    }

    public function test_items_expire(): void
    {
        $store = self::store();

        $store->put('put', 'v', 1);
        $store->put('touched', 'v', 1);
        $store->put('counter', 1, 1);
        $store->add('added', 'v', 1);
        $store->forget('forgotten');
        $store->add('forgotten', 'v', 1);
        $store->forever('forever', 'v');
        $store->put('forever after', 'v', 1);
        $store->forever('forever after', 'v');
        $store->touch('touched', 30);
        $store->increment('counter');
        $keys = ['put', 'touched', 'counter', 'added', 'forgotten', 'forever', 'forever after'];

        $this->assertSame(array_combine($keys, ['v', 'v', 2, 'v', 'v', 'v', 'v']), $store->many($keys));
        // Now the worker has copies of its own, which must go with the items.
        $store->many($keys);

        delay(1100);
        $this->assertSame(array_combine($keys, [null, 'v', null, null, null, 'v', 'v']), $store->many($keys));
        $this->assertFalse($store->touch('put', 30), 'an expired item came back');
        $this->assertTrue($store->add('put', 2, 10), 'an expired item held its key');
    }

    public function test_long_keys_are_told_apart(): void
    {
        $store = self::store();
        $keys = ['', str_repeat('k', 61), str_repeat('k', 62), str_repeat('k', 63), str_repeat('k', 200), str_repeat('k', 200).'2', "bin\0\xff", '17'];

        foreach ($keys as $i => $key) {
            $store->put($key, $i, 60);
        }

        foreach ($keys as $i => $key) {
            $this->assertSame($i, $store->get($key));
        }

        $store->forget($keys[4]);
        $this->assertSame([null, 5], [$store->get($keys[4]), $store->get($keys[5])]);
    }

    public function test_a_value_too_large_is_not_stored_and_does_not_leave_the_old_one(): void
    {
        $log = tempnam(sys_get_temp_dir(), 'spawn-local-cache');
        $previous = (string) ini_set('error_log', $log);

        try {
            $store = self::store(maxBytes: 100);
            $store->put('k', 'small', 60);

            $this->assertFalse($store->put('k', str_repeat('x', 200), 60));
            $this->assertNull($store->get('k'), 'the value that was to be replaced is still served');
            $this->assertFalse($store->put('k', str_repeat('x', 200), 60));
            $this->assertSame(1, substr_count(file_get_contents($log), 'max_value_bytes'));
        } finally {
            ini_set('error_log', $previous);
            unlink($log);
        }
    }

    /** @return array<string, array{mixed, int|float, int}> */
    public static function sums(): array
    {
        return [
            'nothing' => [null, 5, 5],
            'a number' => [2, 5, 7],
            'a number below zero' => [2, -5, -3],
            'a numeric string' => ['2', 5, 7],
            'a fraction' => [2.9, 5, 7],
        ];
    }

    #[DataProvider('sums')]
    public function test_increment(mixed $before, int|float $by, int $sum): void
    {
        $store = self::store();

        if ($before !== null) {
            $store->put('n', $before, 60);
            $store->get('n');
        }

        $this->assertSame($sum, $store->increment('n', $by));
        $this->assertSame($sum, $store->get('n'));
        $this->assertSame($sum - 1, $store->decrement('n'));

        $store->forget('n');
        $this->assertSame(1, $store->increment('n'), 'a forgotten number was counted on');
    }

    /** A write leaves another version, by which every worker knows that its copy is old. */
    public function test_workers_read_what_another_one_wrote(): void
    {
        $tables = LocalTables::make(100);
        $store = new LocalStore($tables);
        $store->put('object', (object) ['a' => 1], 60);
        $store->put('list', ['a' => 1], 60);
        $store->many(['object', 'list']);
        $store->many(['object', 'list']);

        [$seen] = $this->inWorkers(1, $tables, static function (LocalStore $store): array {
            $seen = [$store->get('object')->a, $store->get('list')['a']];
            $store->put('object', (object) ['a' => 2], 60);
            $store->put('list', ['a' => 2], 60);
            $store->put('new', 'n', 60);

            return $seen;
        });

        $this->assertSame([1, 1], $seen);
        $this->assertSame([2, 2, 'n'], [$store->get('object')->a, $store->get('list')['a'], $store->get('new')]);

        $this->inWorkers(1, $tables, static fn (LocalStore $store) => $store->forget('object') && $store->flush());
        $this->assertSame(['object' => null, 'list' => null], $store->many(['object', 'list']));
    }

    public function test_workers_count_together_and_add_once(): void
    {
        $tables = LocalTables::make(5000);

        $added = $this->inWorkers(4, $tables, static function (LocalStore $store): int {
            $added = 0;

            for ($i = 0; $i < 2000; $i++) {
                $store->increment('n');
                $store->increment('fraction', 1.0);
                $added += (int) $store->add("key-{$i}", 1, 60);
            }

            return $added;
        });

        $store = new LocalStore($tables);
        $this->assertSame(8000, $store->get('n'));
        $this->assertSame(8000, (int) $store->get('fraction'));
        $this->assertSame(2000, array_sum($added));
    }

    /**
     * Each worker reads a source, waits and stores; others change the source and forget the key. A
     * reader must never get a value older than the source was when it began.
     */
    public function test_no_worker_brings_an_old_value_back(): void
    {
        $tables = LocalTables::make(100);
        $source = new \Async\SharedTable(2);
        $source->column('n', \Async\SharedTable::TYPE_INT);
        $source->create();
        $source->set('now', ['n' => 0]);
        $source->set('done', ['n' => 0]);

        $stale = $this->inWorkers(4, $tables, static function (LocalStore $store, int $worker) use ($source): int {
            $stale = 0;
            $until = hrtime(true) + 1_000_000_000;

            while (hrtime(true) < $until) {
                if ($worker === 1) {
                    $source->incr('now', 'n');
                    mt_rand(0, 20) === 0 ? $store->flush() : $store->forget('k');
                    // From here on nobody may read what was there before.
                    $source->set('done', ['n' => $source->get('now', 'n')]);
                    // Now and then with no pause at all, to come between the steps of a put().
                    mt_rand(0, 3) === 0 && usleep(mt_rand(0, 50));

                    continue;
                }

                $before = $source->get('done', 'n');
                $value = $store->get('k');

                if ($value === null) {
                    $value = ['is' => $source->get('now', 'n')];
                    mt_rand(0, 3) === 0 && usleep(mt_rand(0, 50));
                    $store->put('k', $value, 60);
                } elseif ($value['is'] < $before) {
                    $stale++;
                }
            }

            return $stale;
        });

        $this->assertSame([0, 0, 0, 0], $stale);
    }

    public function test_a_request_cannot_change_what_another_reads(): void
    {
        $store = self::store();
        $row = (object) ['name' => 'stored'];
        $element = 'stored';
        $list = ['nested' => ['row' => $row]];
        $references = ['nested' => ['element' => &$element]];

        $store->put('object', $row, 60);
        $store->put('list', $list, 60);
        $store->put('references', $references, 60);

        // By whoever stored it, and by whoever read it.
        $row->name = $element = 'changed';
        $store->get('object')->name = 'changed';
        $store->get('list')['nested']['row']->name = 'changed';

        $this->assertSame('stored', $store->get('object')->name);
        $this->assertSame('stored', $store->get('list')['nested']['row']->name);
        $this->assertSame('stored', $store->get('references')['nested']['element']);
    }

    public function test_add_admits_one_of_many_requests(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);

        $results = $this->runParallel(array_fill(0, 10, function () use ($app) {
            $cache = $app->make('cache')->store('local');
            $cache->get('k');
            delay(5);

            return $cache->add('k', 1, 60);
        }));

        $this->assertCount(1, array_filter($results));
    }

    /** The source was read before it changed and the value arrives after the forget(). */
    public function test_a_value_read_before_an_invalidation_is_not_stored_after_it(): void
    {
        foreach (['forget' => 'k', 'flush' => null] as $method => $key) {
            $store = self::store();
            $source = 'old';

            $results = $this->runParallel([
                'fills' => function () use ($store, &$source) {
                    $store->get('k');
                    $value = $source;
                    delay(30);

                    return $store->put('k', $value, 60);
                },
                'updates' => function () use ($store, $method, $key, &$source) {
                    delay(10);
                    $source = 'new';
                    $key === null ? $store->flush() : $store->forget($key);
                },
            ]);

            $this->assertFalse($results['fills'], $method);
            $this->assertNull($this->inRequest(fn () => $store->get('k')), "a stale value survived {$method}()");
            $this->assertSame('new', $this->inRequest(function () use ($store, &$source) {
                $store->get('k');
                $store->put('k', $source, 60);

                return $store->get('k');
            }), 'the next fill was refused as well');
        }
    }

    public function test_a_request_stores_what_it_made_after_its_own_invalidation(): void
    {
        $store = self::store();

        $this->assertSame(['k' => 'new', 'other' => 'other'], $this->inRequest(function () use ($store) {
            $store->many(['k', 'other']);
            $store->forget('k');
            $store->put('k', 'new', 60);
            $store->put('other', 'other', 60);

            return $store->many(['k', 'other']);
        }));

        $this->assertSame('new', $this->inRequest(function () use ($store) {
            $store->get('missing');
            $store->flush();
            $store->put('missing', 'new', 60);

            return $store->get('missing');
        }));
    }

    /** A full table has no row for a key it does not hold, and gives up no item for it. */
    public function test_a_stale_value_is_refused_when_the_table_was_full(): void
    {
        $store = self::store(maxItems: 1);
        $store->put('holds the row', 1, 60);

        $results = $this->runParallel([
            'fills' => function () use ($store) {
                $store->get('k');
                delay(20);

                return $store->put('k', 'old', 60);
            },
            'updates' => function () use ($store) {
                delay(5);
                $store->forget('k');
            },
        ]);

        $this->assertFalse($results['fills']);
        $this->assertSame(1, $store->get('holds the row'));
    }

    /** The row that says a key was forgotten may be given up like any other. */
    public function test_a_stale_value_is_refused_after_the_table_forgot_about_it(): void
    {
        $store = self::store(maxItems: 2);

        $results = $this->runParallel([
            'fills' => function () use ($store) {
                $store->get('k');
                delay(20);

                return $store->put('k', 'old', 60);
            },
            'updates' => function () use ($store) {
                delay(5);
                $store->forget('k');

                foreach (range(1, 5) as $i) {
                    $store->put("key-{$i}", 1, 60);
                }
            },
        ]);

        $this->assertFalse($results['fills']);
    }

    public function test_a_lock_is_held_by_one_worker(): void
    {
        $tables = LocalTables::make(10);

        $held = $this->inWorkers(4, $tables, static function (LocalStore $store): int {
            $overlaps = 0;

            for ($i = 0; $i < 300; $i++) {
                $lock = $store->lock('job', 60);

                if ($lock->get()) {
                    $overlaps += $store->increment('holders') === 1 ? 0 : 1;
                    $store->decrement('holders');
                    $lock->release();
                }
            }

            return $overlaps;
        });

        $this->assertSame([0, 0, 0, 0], $held);
    }

    public function test_a_lock_belongs_to_its_owner(): void
    {
        $store = self::store(maxLocks: 1);
        $lock = $store->lock('job', 1);
        $other = $store->lock('job', 60);

        $this->assertTrue($lock->get());
        $this->assertFalse($other->get());
        $this->assertFalse($other->release());
        $this->assertFalse($other->refresh());
        $this->assertTrue($store->restoreLock('job', $lock->owner())->isOwnedByCurrentProcess());
        $previous = (string) ini_set('error_log', '/dev/null');
        $this->assertFalse($store->lock('no room', 60)->get(), 'a lock was given without a row to hold it');
        ini_set('error_log', $previous);

        $this->assertTrue($lock->refresh(60));
        delay(1100);
        $this->assertFalse($other->get(), 'a refreshed lock expired');
        $this->assertTrue($lock->refresh(1));
        delay(1100);
        $this->assertTrue($other->get(), 'an expired lock was still held');

        $store->flush();
        $this->assertTrue($other->isLocked(), 'flush() let a lock go');
        $store->flushLocks();
        $this->assertFalse($other->isLocked());
    }

    public function test_tags_are_refused(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);

        $this->expectException(\BadMethodCallException::class);
        $app->make('cache')->store('local')->tags('users');
    }

    /** forget() suspends to send its message, and the row may change once more meanwhile. */
    public function test_an_invalidation_after_ones_own_refuses_the_value_made_before_it(): void
    {
        $store = self::store();

        $results = $this->runParallel([
            'first' => function () use ($store) {
                $store->forget('k');
                delay(20);

                return $store->put('k', 'first', 60);
            },
            'second' => function () use ($store) {
                delay(5);
                $store->forget('k');
            },
        ]);

        $this->assertFalse($results['first']);
    }

    /** The rate limiter's first hit after somebody's clear() is an add(), and must take. */
    public function test_a_refusal_is_for_put_alone_and_only_once(): void
    {
        $store = self::store();

        $results = $this->runParallel([
            'request' => function () use ($store) {
                $store->many(['added', 'counted', 'put']);
                delay(20);

                return [
                    $store->add('added', 1, 60),
                    $store->increment('counted'),
                    $store->put('put', 1, 60),
                    $store->put('put', 1, 60),
                ];
            },
            'clears' => function () use ($store) {
                delay(5);
                array_map($store->forget(...), ['added', 'counted', 'put']);
            },
        ]);

        $this->assertSame([true, 1, false, true], $results['request']);
    }

    public function test_no_room_switches_the_cache_off(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local', 'max_items' => 0]]);
        $store = $app->make('cache')->store('local')->getStore();

        $this->assertFalse($store->put('k', 1, 60));
        $this->assertFalse($store->add('k', 1, 60));
        $this->assertSame(1, $store->increment('k'));
        $this->assertNull($store->get('k'));
    }

    public function test_values_that_look_like_a_miss_are_kept(): void
    {
        $store = self::store();

        foreach ([false, 0, '', []] as $value) {
            $store->put('k', $value, 60);
            $this->assertSame($value, $store->get('k'));
        }
    }

    /** Laravel's own setting, false in a new application, is about payloads somebody else may have written. */
    public function test_objects_survive_the_setting_for_foreign_payloads(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']], beforeBoot: static function ($app): void {
            $app->make('config')->set('cache.serializable_classes', false);
        });
        $cache = $app->make('cache')->store('local');

        $cache->put('k', (object) ['a' => 1], 60);

        $this->assertSame(1, $cache->get('k')->a);
    }

    /** remember() takes a stored null for none and reads the source again. */
    public function test_a_stored_null_does_not_let_a_stale_value_in(): void
    {
        $store = self::store();
        $store->put('k', null, 60);

        $results = $this->runParallel([
            'fills' => function () use ($store) {
                $store->get('k');
                delay(20);

                return $store->put('k', 'old', 60);
            },
            'updates' => function () use ($store) {
                delay(5);
                $store->forget('k');
            },
        ]);

        $this->assertFalse($results['fills']);
    }

    public function test_a_cloned_repository_is_the_same_cache(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);
        $cache = $app->make('cache')->store('local');
        $clone = clone $cache;

        $clone->put('k', 1, 60);
        $this->assertSame(1, $cache->get('k'));

        $results = $this->runParallel([
            'fills' => function () use ($cache) {
                $cache->get('other');
                delay(20);

                return $cache->put('other', 'old', 60);
            },
            'updates' => function () use ($clone) {
                delay(5);
                $clone->forget('other');
            },
        ]);
        $this->assertFalse($results['fills'], 'the clone counts its own invalidations');
    }

    /** @return array<string, array{\Closure(object): mixed}> */
    public static function placesToHide(): array
    {
        return [
            'the value itself' => [static fn (object $refused) => $refused],
            'an array' => [static fn (object $refused) => ['a' => [$refused]]],
            'a property' => [static fn (object $refused) => (object) ['a' => $refused]],
            'a container of PHP' => [static fn (object $refused) => new \ArrayObject([$refused])],
        ];
    }

    /** What cache.serializable_classes kept another store from building must not be built here. */
    #[DataProvider('placesToHide')]
    public function test_an_object_another_store_refused_is_not_stored(\Closure $hide): void
    {
        $refused = unserialize(serialize(new \DateTimeZone('UTC')), ['allowed_classes' => false]);
        $this->assertInstanceOf(\__PHP_Incomplete_Class::class, $refused);
        $store = self::store();

        $this->assertFalse($store->put('k', $hide($refused), 60));
        $this->assertFalse($store->add('k', $hide($refused), 60));
        $this->assertNull($store->get('k'));
    }

    /** Each request that misses makes a map of its own. */
    public function test_a_map_frees_its_values(): void
    {
        $value = (object) [];
        $reference = \WeakReference::create($value);
        $map = new BoundedMap(1);
        $map->put('k', $value);

        unset($map, $value);

        $this->assertNull($reference->get());
    }

    public function test_an_object_that_refers_to_itself_is_stored(): void
    {
        $value = (object) ['a' => 1];
        $value->self = $value;
        $store = self::store();

        $this->assertTrue($store->put('k', $value, 60));
        $this->assertSame($store->get('k')->a, $store->get('k')->self->self->a);
    }

    /** The table has no order of its own, but what a worker keeps does. */
    public function test_a_map_gives_up_the_entry_used_longest_ago(): void
    {
        $map = new BoundedMap(3);
        $map->put('idle', 1);
        $map->put('b', 1);
        $map->put('a', 1);

        // Leaves a long gap in the numbers before the next to go.
        for ($i = 0; $i < 1000; $i++) {
            $map->markUsed('b');
            $map->markUsed('a');
        }

        $map->put('c', 1);
        $map->put('d', 1);

        $this->assertSame([null, null, 1, 1, 1], array_map($map->peek(...), ['idle', 'b', 'a', 'c', 'd']));
    }

    public function test_a_worker_keeps_few_items_and_reads_the_rest(): void
    {
        $store = self::store(workerBytes: 1);

        foreach (['a', 'b', 'c'] as $key) {
            $store->put($key, (object) ['is' => $key], 60);
        }

        for ($i = 0; $i < 3; $i++) {
            foreach (['a', 'b', 'c'] as $key) {
                $this->assertSame($key, $store->get($key)->is);
                $this->assertSame($key, $store->get($key)->is);
            }
        }
    }

    /** What a server hands to its workers, which make their application after it. */
    public function test_an_application_takes_the_tables_of_its_server(): void
    {
        $config = ['local' => ['driver' => 'local'], 'other' => ['driver' => 'array']];
        $server = $this->appWithStores($config, worker: false);
        $tables = $server->make(LocalTables::class)->all($server->make('config'));
        $this->assertSame(['local'], array_keys($tables));

        $server->make('cache')->store('local')->put('k', 'shared', 60);
        $adopted = new \ReflectionProperty(LocalTables::class, 'adopted');

        try {
            // Not adopt(), which also waits for the end of the worker: LocalCacheE2ETest has one.
            $adopted->setValue(null, $tables);

            $this->assertSame('shared', $this->appWithStores($config)->make('cache')->store('local')->get('k'));
        } finally {
            $adopted->setValue(null, null);
        }

        $this->assertNull($this->appWithStores($config)->make('cache')->store('local')->get('k'), 'two applications share a cache');
    }

    /** An item in use must outlive any number of new ones that nobody asks for again. */
    public function test_an_item_in_use_survives_a_stream_of_new_ones(): void
    {
        $store = self::store(maxItems: 1000);
        $store->put('used', 'v', 60);

        for ($i = 0; $i < 20; $i++) {
            for ($n = 0; $n < 200; $n++) {
                // As remember() does it, which is how most values come in.
                $store->get("new-{$i}-{$n}");
                $store->put("new-{$i}-{$n}", 1, 60);
            }

            delay(11);
            $this->assertSame('v', $store->get('used'), "given up after {$i} rounds");
        }
    }

    /** forget() of keys the store does not hold is common, and must cost neither items nor the values being made. */
    public function test_forgetting_absent_keys_costs_a_full_store_nothing(): void
    {
        $store = self::store(maxItems: 100);

        foreach (range(1, 100) as $i) {
            $store->put("item-{$i}", $i, 60);
        }

        $results = $this->runParallel([
            'fills' => function () use ($store) {
                $store->get('k');
                delay(20);

                return $store->put('k', 'made', 60);
            },
            'forgets' => function () use ($store) {
                delay(5);

                foreach (range(1, 20) as $i) {
                    $store->forget("absent-{$i}");
                }
            },
        ]);

        $this->assertTrue($results['fills']);
        $this->assertCount(100, array_filter($store->many([...array_map(static fn (int $i): string => "item-{$i}", range(1, 100)), 'k'])));
    }

    /** Items are counted by the table; what a worker keeps of them is limited by size. */
    public function test_a_worker_keeps_no_more_than_its_share_of_large_values(): void
    {
        $map = new BoundedMap(100);
        $map->put('small', 1, 10);
        $map->put('large', 2, 60);
        $map->markUsed('small');
        $map->put('new', 3, 50);

        $this->assertSame([1, null, 3], [$map->peek('small'), $map->peek('large'), $map->peek('new')]);

        $map->put('new', 4, 90);
        $this->assertSame([1, 4], [$map->peek('small'), $map->peek('new')]);

        $map->put('too large', 5, 1000);
        $this->assertSame([null, null], [$map->peek('small'), $map->peek('new')]);
    }

    /** Of the many requests that missed a key, those that store it later write over the first one's value. */
    public function test_a_value_in_the_store_is_never_hidden_by_the_next_one(): void
    {
        $tables = LocalTables::make(10);
        (new LocalStore($tables))->put('k', 'v', 60);

        $wrong = $this->inWorkers(4, $tables, static function (LocalStore $store, int $worker): int {
            $write = fn () => $this->writeUnlessForgotten('=k', $this->columns('k', 'v'), 60, $this->forgets('=k'));
            $wrong = 0;

            for ($i = 0; $i < 20000; $i++) {
                $wrong += match (true) {
                    $worker < 3 => $write->call($store) ? 0 : 1,
                    $worker === 3 => $store->get('k') === null ? 1 : 0,
                    default => (int) $store->add('k', 'added', 60),
                };
            }

            return $wrong;
        });

        $this->assertSame([0, 0, 0, 0], $wrong);
    }

    /** The cache may be off; what the locks protect is there all the same. */
    public function test_locks_are_shared_when_the_cache_is_off(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local', 'max_items' => 0]], worker: false);
        $tables = $app->make(LocalTables::class)->all($app->make('config'));

        [$other] = $this->inWorkers(1, $tables['local'], static fn (LocalStore $store): bool => $store->lock('job', 60)->get());

        $this->assertTrue($other);
        $this->assertFalse($app->make('cache')->store('local')->lock('job', 60)->get());
    }

    public function test_a_lock_whose_time_is_over_is_neither_prolonged_nor_in_the_way(): void
    {
        $store = self::store(maxLocks: 1);
        $late = $store->lock('job', 0.05);
        $this->assertTrue($late->get());
        delay(80);

        $this->assertFalse($late->refresh(60), 'a lock that somebody else may have had meanwhile was prolonged');
        $this->assertFalse($late->isLocked());

        $other = $store->lock('another job', 60);
        $this->assertTrue($other->get(), 'a lock that is over kept the only row');
        $this->assertFalse($late->get());
        $this->assertFalse($late->release());
        $this->assertTrue($other->isLocked());
    }

    /** One of the reasons an item can stop being served although it is still in its place. */
    public function test_a_touched_item_has_its_new_time_in_every_worker(): void
    {
        $tables = LocalTables::make(10);
        [$store, $other] = [new LocalStore($tables), new LocalStore($tables)];
        $store->put('k', ['v'], 60);
        $store->get('k');

        $other->touch('k', 1);
        $this->assertSame(['v'], $store->get('k'));
        delay(1100);

        $this->assertNull($store->get('k'));
    }

    /** A row can be gone between two looks at it without the table being full. */
    public function test_nothing_is_given_up_while_there_is_room(): void
    {
        $tables = LocalTables::make(1000);
        $store = new LocalStore($tables);
        $keys = array_map(static fn (int $i): string => "bystander-{$i}", range(1, 500));
        $store->putMany(array_fill_keys($keys, 1), 60);

        $this->inWorkers(4, $tables, static function (LocalStore $store): void {
            for ($i = 0; $i < 20000; $i++) {
                $store->add('flag', 1, 60) && $store->forget('flag');
            }
        });

        $this->assertCount(500, array_filter($store->many($keys)));
    }

    /** Keys share the counters of forgets, and a request knows of its own ones. */
    public function test_forgetting_another_key_does_not_refuse_ones_own_value(): void
    {
        $store = self::store();
        $group = (new \ReflectionMethod(LocalStore::class, 'group'))->getClosure();

        for ($i = 0; $group("=other-{$i}") !== $group('=k'); $i++);

        $this->assertTrue($this->inRequest(function () use ($store, $i) {
            $store->get('k');
            $store->forget("other-{$i}");

            return $store->put('k', 'v', 60);
        }));

        $results = $this->runParallel([
            'flushes' => function () use ($store) {
                $store->flush();
                $store->get('k');
                $store->flush();
                delay(20);

                return $store->put('k', 'old', 60);
            },
            'updates' => function () use ($store) {
                delay(5);
                $store->forget('k');
            },
        ]);
        $this->assertFalse($results['flushes'], 'a flush() of its own made a request deaf to others');
    }

    public function test_a_worker_keeps_no_more_entries_than_there_are_items(): void
    {
        $store = self::store(maxItems: 10);

        for ($i = 0; $i < 200; $i++) {
            $store->put("key-{$i}", 'v', 60);
            $store->get("key-{$i}");
        }

        $kept = (fn (): int => count((fn (): array => $this->usedAt)->call($this->read)))->call($store);
        $this->assertLessThanOrEqual(10, $kept);
    }

    /** Items that are over make room before any that is not, however full of them the table is. */
    public function test_an_item_goes_only_when_none_is_over(): void
    {
        $store = self::store(maxItems: 1000);
        $lasting = array_map(static fn (int $i): string => "lasting-{$i}", range(1, 900));
        $store->putMany(array_fill_keys($lasting, 1), 60);

        for ($round = 0; $round < 3; $round++) {
            foreach (range(1, 100) as $i) {
                $store->put("short-{$round}-{$i}", 1, 1);
            }

            delay(1050);
        }

        $this->assertCount(900, array_filter($store->many($lasting)));
    }

    /** The workers before a reload still serve and store while the new ones boot. */
    public function test_a_booting_worker_finds_nothing_of_the_code_before(): void
    {
        $store = self::store();
        $store->put('k', 'old', 60);
        $store->put('n', 5, 60);
        $booting = new \ReflectionProperty(LocalTables::class, 'booting');

        try {
            $booting->setValue(null, true);
            $repository = new CacheRepository($store);

            $this->assertNull($store->get('k'));
            $this->assertSame('new', $repository->remember('other', 60, fn () => 'new'));
            $this->assertSame('new', $repository->remember('k', 60, fn () => 'new'));
            $this->assertSame(1, $store->increment('n'));
            $this->assertTrue($store->lock('job', 60)->get());
        } finally {
            LocalTables::booted();
        }

        $this->assertSame(['k' => 'old', 'other' => null, 'n' => 5], $store->many(['k', 'other', 'n']));
    }

    public function test_the_longest_times_are_for_ever(): void
    {
        $store = self::store();

        $this->assertTrue($store->put('k', 'v', PHP_INT_MAX));
        $this->assertTrue($store->touch('k', PHP_INT_MAX));
        $this->assertTrue($store->lock('job', PHP_INT_MAX)->get());
        $this->assertSame('v', $store->get('k'));
        $this->assertTrue($store->lock('job')->isLocked());
    }

    /** Coroutines are cancelled after the cache was emptied, and destructors run later still. */
    public function test_a_worker_that_has_left_stores_nothing(): void
    {
        $store = self::store();
        $store->put('k', 'new', 60);
        $left = new \ReflectionProperty(LocalTables::class, 'left');

        try {
            $left->setValue(null, true);

            $this->assertFalse($store->put('k', 'old', 60));
            $this->assertFalse($store->put('n', 5, 60));
            $this->assertFalse($store->add('other', 'old', 60));
            $this->assertFalse($store->touch('k', 1));
            $this->assertSame(1, $store->increment('n'));
            $this->assertNull($store->get('k'));

            // It leaves while a class's own __serialize() waits.
            $left->setValue(null, false);
            $this->assertFalse($store->put('other', new LeavesWhileSerialized(), 60));
        } finally {
            $left->setValue(null, false);
        }

        $this->assertSame(['k' => 'new', 'other' => null, 'n' => null], $store->many(['k', 'other', 'n']));
    }
}
