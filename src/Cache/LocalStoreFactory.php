<?php

namespace Spawn\Laravel\Cache;

use Illuminate\Contracts\Foundation\Application;
use Illuminate\Queue\Events\JobProcessing;
use Spawn\Laravel\Foundation\AsyncApplication;

/**
 * Builds the store of the `local` cache driver from its entry in `cache.stores`.
 *
 * @internal
 */
final class LocalStoreFactory
{
    /**
     * @param  array<string, mixed>  $config
     */
    public static function make(Application $app, array $config, array|bool|null $serializableClasses): LocalStore
    {
        $channel = null;
        $serves = static fn (): bool => $app instanceof AsyncApplication && $app->isAsyncModeEnabled();

        if ($config['pubsub'] ?? false) {
            $channel = new InvalidationChannel(
                static fn () => $app->make('redis'),
                $config['connection'] ?? 'default',
                $config['channel'] ?? 'spawn:cache:'.$config['store'],
                // Only a worker listens: a subscriber would keep a finished command from exiting.
                $serves,
            );
        }

        $store = new LocalStore(
            (int) ($config['max_items'] ?? 10000),
            (bool) ($config['serialize'] ?? true),
            $serializableClasses,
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
}
