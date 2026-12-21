<?php

namespace Spawn\Laravel\Cache;

use Illuminate\Contracts\Foundation\Application;
use Illuminate\Queue\Events\JobProcessing;
use Illuminate\Redis\RedisManager;
use Spawn\Laravel\Foundation\AsyncApplication;

/**
 * Builds the store of the `local` cache driver from its entry in `cache.stores`.
 *
 * @internal
 */
final class LocalStoreFactory
{
    /**
     * Seconds to wait for a Redis that does not answer at all, where the connection sets no limit of
     * its own: PHP's is 60, and forget() would hold its request for that long.
     */
    public const REDIS_TIMEOUT = 3.0;

    /**
     * @param  array<string, mixed>  $config
     */
    public static function make(Application $app, array $config): LocalStore
    {
        $channel = null;
        $serves = static fn (): bool => $app instanceof AsyncApplication && $app->isAsyncModeEnabled();

        if ($config['pubsub'] ?? false) {
            $connection = $config['connection'] ?? 'default';
            $managers = [];

            $channel = new InvalidationChannel(
                // Anew once the worker serves: the pool is set up between its boot and that.
                static function () use ($app, $connection, $serves, &$managers): RedisManager {
                    return $managers[(int) $serves()] ??= self::withTimeouts($app->make('redis'), $connection);
                },
                $connection,
                $config['channel'] ?? 'spawn:cache:'.$config['store'],
                // Only a worker listens: a subscriber would keep a finished command from exiting.
                $serves,
            );
        }

        $store = new LocalStore(
            (int) ($config['max_items'] ?? 1000),
            (bool) ($config['serialize'] ?? true),
            $channel,
        );

        if ($channel !== null && ! $serves() && $app->bound('events')) {
            $reference = \WeakReference::create($store);

            $app->make('events')->listen(
                JobProcessing::class,
                static fn () => $reference->get()?->dropUnlessListening(),
            );
        }

        return $store;
    }

    /**
     * The application's Redis manager with connections of its own, which give up in time.
     */
    private static function withTimeouts(RedisManager $manager, string $connection): RedisManager
    {
        $manager = clone $manager;

        (function () use ($connection): void {
            $this->connections = [];

            if (is_array($this->config[$connection] ?? null)) {
                $this->config[$connection] += ['timeout' => LocalStoreFactory::REDIS_TIMEOUT, 'read_timeout' => LocalStoreFactory::REDIS_TIMEOUT];
            }
        })->call($manager);

        return $manager;
    }
}
