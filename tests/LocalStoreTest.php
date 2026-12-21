<?php

namespace Spawn\Laravel\Tests;

use Illuminate\Cache\CacheServiceProvider;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Config\Repository;
use Illuminate\Events\EventServiceProvider;
use Illuminate\Filesystem\Filesystem;
use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\Attributes\DataProvider;
use Spawn\Laravel\AsyncServiceProvider;
use Spawn\Laravel\Cache\LocalStore;
use Spawn\Laravel\Foundation\AsyncApplication;
use Spawn\Laravel\Foundation\WorkerBootstrap;

use function Async\delay;

class LocalStoreTest extends AsyncTestCase
{
    protected function tearDown(): void
    {
        Carbon::setTestNow();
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

    public function test_requests_of_one_worker_share_values(): void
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

        $this->assertSame([null, 'b', 'c'], [$cache->get('a'), $cache->get('b'), $cache->get('c')]);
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
        $store = new LocalStore(maxItems: 3);

        foreach (range(1, 10) as $i) {
            $write($store, "key-{$i}");
        }

        $kept = array_filter($store->many(array_map(static fn (int $i): string => "key-{$i}", range(1, 10))));

        $this->assertSame(['key-8' => 1, 'key-9' => 1, 'key-10' => 1], $kept);
    }

    /** @return array<string, array{\Closure(LocalStore): mixed}> */
    public static function uses(): array
    {
        return [
            'get' => [fn (LocalStore $store) => $store->get('old')],
            'many' => [fn (LocalStore $store) => $store->many(['old'])],
            'put' => [fn (LocalStore $store) => $store->put('old', 1, 60)],
            'touch' => [fn (LocalStore $store) => $store->touch('old', 60)],
            'increment' => [fn (LocalStore $store) => $store->increment('old')],
        ];
    }

    #[DataProvider('uses')]
    public function test_the_least_recently_used_item_is_evicted(\Closure $use): void
    {
        $store = new LocalStore(maxItems: 2);
        $store->put('old', 1, 60);
        $store->put('idle', 1, 60);

        $use($store);
        $store->put('new', 1, 60);

        $this->assertNotNull($store->get('old'));
        $this->assertNull($store->get('idle'));
        $this->assertNotNull($store->get('new'));
    }

    /** One item left alone while others are read very often puts a long gap before the next to go. */
    public function test_eviction_order_survives_a_long_run_of_hits(): void
    {
        $store = new LocalStore(maxItems: 3);
        $store->put('idle', 1, 60);
        $store->put('b', 1, 60);
        $store->put('a', 1, 60);

        for ($i = 0; $i < 1000; $i++) {
            $store->get('b');
            $store->get('a');
        }

        $store->put('c', 1, 60);
        $store->put('d', 1, 60);

        $this->assertSame(
            ['idle' => null, 'b' => null, 'a' => 1, 'c' => 1, 'd' => 1],
            $store->many(['idle', 'b', 'a', 'c', 'd']),
        );
    }

    public function test_items_expire(): void
    {
        Carbon::setTestNow('2026-01-01 00:00:00');
        $store = new LocalStore();

        $store->put('put', 1, 10);
        $store->put('touched', 1, 10);
        $store->put('counter', 1, 10);
        $store->forever('forever', 1);
        $store->touch('touched', 30);
        $store->increment('counter');

        Carbon::setTestNow('2026-01-01 00:00:09');
        $this->assertSame(
            ['put' => 1, 'touched' => 1, 'counter' => 2, 'forever' => 1],
            $store->many(['put', 'touched', 'counter', 'forever']),
        );

        Carbon::setTestNow('2026-01-01 00:00:10');
        $this->assertSame(
            ['put' => null, 'touched' => 1, 'counter' => null, 'forever' => 1],
            $store->many(['put', 'touched', 'counter', 'forever']),
        );
        $this->assertFalse($store->touch('put', 30), 'an expired item came back');
        $this->assertTrue($store->add('put', 2, 10), 'an expired item held its key');
    }

    public function test_a_request_cannot_change_what_another_reads(): void
    {
        $store = new LocalStore();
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

    public function test_objects_are_shared_when_serialization_is_off(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local', 'serialize' => false]]);
        $cache = $app->make('cache')->store('local');
        $row = (object) [];

        $cache->put('object', $row, 60);

        $this->assertSame($row, $cache->get('object'));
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
            $store = new LocalStore();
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
        $store = new LocalStore();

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

    /** Invalidations are remembered for as many keys as the store holds; past that the older ones count as all keys. */
    public function test_a_stale_value_is_refused_after_many_other_invalidations(): void
    {
        $store = new LocalStore(maxItems: 2);

        $stored = $this->runParallel([
            'fills' => function () use ($store) {
                $store->get('k');
                delay(20);

                return $store->put('k', 'old', 60);
            },
            'invalidates' => function () use ($store) {
                delay(5);
                foreach (['k', 'a', 'b', 'c'] as $key) {
                    $store->forget($key);
                }
            },
        ]);

        $this->assertFalse($stored['fills']);
    }

    public function test_locks_are_shared_by_the_worker_and_expired_ones_do_not_pile_up(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);

        $results = $this->runParallel([
            'holds' => function () use ($app) {
                $lock = $app->make('cache')->store('local')->lock('job', 60);
                $held = $lock->get();
                delay(20);
                $lock->release();

                return $held;
            },
            'waits' => function () use ($app) {
                delay(5);

                return $app->make('cache')->store('local')->lock('job', 60)->get();
            },
        ]);

        $this->assertSame(['holds' => true, 'waits' => false], $results);

        Carbon::setTestNow('2026-01-01 00:00:00');
        $store = new LocalStore();
        $this->assertTrue($store->lock('kept')->get());

        for ($i = 0; $i < 5000; $i++) {
            $store->lock("lock-{$i}", 1)->get();
            Carbon::setTestNow(Carbon::now()->addSeconds(2));
        }

        $this->assertLessThanOrEqual(1000, count($store->locks));
        $this->assertFalse($store->lock('kept')->get(), 'a lock without an expiry was swept');
    }

    public function test_tags_are_refused_rather_than_kept_apart_per_worker(): void
    {
        $app = $this->appWithStores(['local' => ['driver' => 'local']]);

        $this->expectException(\BadMethodCallException::class);
        $app->make('cache')->store('local')->tags('users');
    }

    /** forget() suspends to send its message, and the row may change once more meanwhile. */
    public function test_an_invalidation_after_ones_own_refuses_the_value_made_before_it(): void
    {
        $store = new LocalStore();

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
        $store = new LocalStore();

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
        $store = new LocalStore(maxItems: 0);

        $this->assertFalse($store->put('k', 1, 60));
        $this->assertFalse($store->add('k', 1, 60));
        $this->assertSame(1, $store->increment('k'));
        $this->assertNull($store->get('k'));
    }

    public function test_values_that_look_like_a_miss_are_kept(): void
    {
        $store = new LocalStore();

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
        $store = new LocalStore();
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

    public function test_a_destructor_may_use_the_store(): void
    {
        $store = new LocalStore(copiesObjects: false);
        $store->put('k', new class($store) {
            public function __construct(private readonly LocalStore $store)
            {
            }

            public function __destruct()
            {
                $this->store->forget('k');
            }
        }, 60);

        $store->put('k', 'next', 60);
        $store->put('k', 'last', 60);

        $this->assertSame('last', $store->get('k'));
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
        $store = new LocalStore();

        $this->assertFalse($store->put('k', $hide($refused), 60));
        $this->assertFalse($store->add('k', $hide($refused), 60));
        $this->assertNull($store->get('k'));
    }

    /** Each request that misses makes a map of its own. */
    public function test_a_map_frees_its_values(): void
    {
        $value = (object) [];
        $reference = \WeakReference::create($value);
        $map = new \Spawn\Laravel\Cache\BoundedMap(1);
        $map->put('k', $value);

        unset($map, $value);

        $this->assertNull($reference->get());
    }

    public function test_an_object_that_refers_to_itself_is_stored(): void
    {
        $value = (object) ['a' => 1];
        $value->self = $value;
        $store = new LocalStore();

        $this->assertTrue($store->put('k', $value, 60));
        $this->assertSame($store->get('k')->a, $store->get('k')->self->self->a);
    }
}
