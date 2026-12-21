<?php

namespace Spawn\Laravel\Cache;

use Illuminate\Cache\ArrayLock;
use Illuminate\Cache\RetrievesMultipleKeys;
use Illuminate\Contracts\Cache\CanFlushLocks;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\Store;
use Illuminate\Support\Carbon;
use ReflectionReference;
use WeakReference;

use function Async\coroutine_context;

/**
 * A cache in the worker's memory, shared by every request the worker serves.
 *
 * The opposite of {@see AsyncArrayStore}, which belongs to one request. It holds at most
 * `$maxItems` items and evicts the least recently used one to take another, so a write never
 * fails for lack of room.
 *
 * A write reaches this worker only: each worker fills its own copy. forget() and flush() reach
 * the other workers and processes when the store has an {@see InvalidationChannel}.
 *
 * Laravel's ArrayStore is not the parent on purpose: its increment(), touch() and tags() write
 * past the limit, the eviction order and the invalidation. Tags are not supported, because their
 * identifiers are random and every worker would have its own.
 */
final class LocalStore implements CanFlushLocks, LockProvider, Store
{
    use RetrievesMultipleKeys;

    /** How many missed keys one coroutine is remembered by, so that a long-lived one cannot collect them. */
    private const MISSES_PER_COROUTINE = 1000;

    /** Below this many locks the expired ones are not worth looking for. */
    private const LOCK_SWEEP_MINIMUM = 1000;

    private static int $nextId = 0;

    /**
     * Read and written by {@see ArrayLock}.
     *
     * @var array<array-key, array{owner: ?string, expiresAt: ?Carbon}>
     */
    public array $locks = [];

    private int $lockSweepAt = self::LOCK_SWEEP_MINIMUM;

    /** @var BoundedMap<array{value: mixed, serialized: bool, expiresAt: float|int}> */
    private readonly BoundedMap $items;

    /** Counts invalidations, so that a value read before one is told from a value read after it. */
    private int $clock = 0;

    /** @var BoundedMap<int>  the clock of each key's last invalidation */
    private readonly BoundedMap $invalidatedAt;

    /** The clock of the last flush, or of the newest record `$invalidatedAt` gave up. */
    private int $invalidatedFloor = 0;

    private readonly string $missesKey;

    private readonly bool $tracksMisses;

    /**
     * @param  bool  $serializesObjects  keep a value that holds an object as a serialized copy, so that
     *                                   no request changes what another one reads
     * @param  array|bool|null  $serializableClasses  the classes unserialize() may build, null for any
     */
    public function __construct(
        int $maxItems = 10000,
        private readonly bool $serializesObjects = true,
        private readonly array|bool|null $serializableClasses = null,
        private readonly ?InvalidationChannel $channel = null,
    ) {
        $this->items = new BoundedMap(max(1, $maxItems));
        $this->invalidatedAt = new BoundedMap(max(1, $maxItems));
        $this->missesKey = 'spawn.cache.local.misses.'.(++self::$nextId);
        $this->tracksMisses = function_exists('Async\coroutine_context');

        // Weakly: the subscriber's coroutine outlives every request, and must not keep the store alive.
        $store = WeakReference::create($this);

        $this->channel?->onInvalidation(static function (?string $key) use ($store): void {
            $key === null ? $store->get()?->dropAll() : $store->get()?->drop($key);
        });
    }

    public function __destruct()
    {
        $this->channel?->stop();
    }

    public function get($key)
    {
        $item = $this->live($key);

        if ($item === null) {
            $this->misses(create: true)?->put($key, $this->clock);

            return null;
        }

        $this->items->markUsed($key);

        // For a store filled at boot, before the worker could listen.
        $this->channel?->listen();

        // Last: a class's own __unserialize() may suspend.
        return $item['serialized'] ? $this->unserialize($item['value']) : $item['value'];
    }

    /**
     * Store an item, unless this coroutine missed the key and the key was invalidated since:
     * the value was then read from a source that has changed, and storing it would undo the
     * invalidation. False says the value was not stored.
     */
    public function put($key, $value, $seconds)
    {
        // First: a class's own __serialize() may suspend, and the key be invalidated meanwhile.
        $item = $this->item($value, $this->expiration($seconds));
        $missedAt = $this->misses()?->remove($key);

        if ($missedAt !== null && $missedAt < ($this->invalidatedAt->peek($key) ?? $this->invalidatedFloor)) {
            return false;
        }

        $this->write($key, $item);

        return true;
    }

    /**
     * Store an item if the key has none. Nothing suspends between the look and the write, so of
     * the coroutines of one worker exactly one succeeds.
     */
    public function add(string $key, mixed $value, int $seconds): bool
    {
        $item = $this->item($value, $this->expiration($seconds));

        if ($this->live($key) !== null) {
            return false;
        }

        $this->misses()?->remove($key);
        $this->write($key, $item);

        return true;
    }

    public function increment($key, $value = 1)
    {
        $item = $this->live($key);

        if ($item === null) {
            $this->misses()?->remove($key);
            $this->write($key, $this->item($value, 0));

            return $value;
        }

        $current = $item['serialized'] ? $this->unserialize($item['value']) : $item['value'];
        $incremented = ((int) $current) + $value;

        $this->write($key, $this->item($incremented, $item['expiresAt']));

        return $incremented;
    }

    public function decrement($key, $value = 1)
    {
        return $this->increment($key, $value * -1);
    }

    public function forever($key, $value)
    {
        return $this->put($key, $value, 0);
    }

    public function touch($key, $seconds)
    {
        $item = $this->live($key);

        if ($item === null) {
            return false;
        }

        $item['expiresAt'] = $this->expiration($seconds);

        $this->items->put($key, $item);

        return true;
    }

    /**
     * Remove an item here and, with an invalidation channel, everywhere else. The others are told
     * even when this worker has no such item. Whether they had it is not known, so the answer then
     * is whether they were told, now or as soon as Redis is back.
     */
    public function forget($key)
    {
        $existed = $this->live($key) !== null;

        $this->drop($key);

        // What this coroutine stores next was made after its own forget(), but the message below
        // suspends, and somebody else's forget() may arrive before that.
        $this->misses(create: true)?->put($key, $this->clock);

        return $this->channel === null ? $existed : $this->channel->publishForget($key);
    }

    /** Remove every item here and, with an invalidation channel, everywhere else. */
    public function flush()
    {
        $this->dropAll();
        $this->misses()?->clear();

        return $this->channel === null || $this->channel->publishFlush();
    }

    public function getPrefix()
    {
        // The memory is this store's alone, so there is nobody to keep keys apart from.
        return '';
    }

    public function lock($name, $seconds = 0, $owner = null)
    {
        $this->sweepLocks();

        return new ArrayLock($this, $name, $seconds, $owner);
    }

    public function restoreLock($name, $owner)
    {
        return $this->lock($name, 0, $owner);
    }

    public function flushLocks(): bool
    {
        $this->locks = [];

        return true;
    }

    public function hasSeparateLockStore(): bool
    {
        return true;
    }

    /**
     * Drop every item unless other processes' invalidations reach this one. A queue worker is
     * long-lived and listens to nobody, so it starts each job with an empty store.
     */
    public function dropUnlessListening(): void
    {
        if ($this->channel !== null && ! $this->channel->isListening()) {
            $this->dropAll();
        }
    }

    private function drop(string $key): void
    {
        $this->items->remove($key);

        $forgotten = $this->invalidatedAt->put($key, ++$this->clock);

        if ($forgotten !== null) {
            $this->invalidatedFloor = $forgotten;
        }
    }

    private function dropAll(): void
    {
        $this->items->clear();
        $this->invalidatedAt->clear();
        $this->invalidatedFloor = ++$this->clock;
    }

    /**
     * @return array{value: mixed, serialized: bool, expiresAt: float|int}|null
     */
    private function live(string $key): ?array
    {
        $item = $this->items->peek($key);

        if ($item !== null && $item['expiresAt'] !== 0 && $this->now() >= $item['expiresAt']) {
            $this->items->remove($key);

            return null;
        }

        return $item;
    }

    /**
     * @return array{value: mixed, serialized: bool, expiresAt: float|int}
     */
    private function item(mixed $value, float|int $expiresAt): array
    {
        $serialized = $this->serializesObjects && self::isShared($value);

        return [
            'value' => $serialized ? serialize($value) : $value,
            'serialized' => $serialized,
            'expiresAt' => $expiresAt,
        ];
    }

    /**
     * @param  array{value: mixed, serialized: bool, expiresAt: float|int}  $item
     */
    private function write(string $key, array $item): void
    {
        $this->items->put($key, $item);

        // An empty store has nothing to invalidate, so this is the first moment listening matters.
        $this->channel?->listen();
    }

    private function expiration(int $seconds): float|int
    {
        return $seconds > 0 ? $this->now() + $seconds : 0;
    }

    /**
     * Whether a copy of the value would still share something with the original: an object, or
     * an array element that is a PHP reference. Scalars and plain arrays are copied on write.
     */
    private static function isShared(mixed $value): bool
    {
        if (! is_array($value)) {
            return is_object($value);
        }

        foreach ($value as $key => $element) {
            if (is_object($element)
                || ReflectionReference::fromArrayElement($value, $key) !== null
                || (is_array($element) && self::isShared($element))) {
                return true;
            }
        }

        return false;
    }

    private function unserialize(string $value): mixed
    {
        return $this->serializableClasses === null
            ? unserialize($value)
            : unserialize($value, ['allowed_classes' => $this->serializableClasses]);
    }

    /**
     * The keys the calling coroutine looked up and did not find, each with the clock at that moment.
     *
     * @return BoundedMap<int>|null
     */
    private function misses(bool $create = false): ?BoundedMap
    {
        if (! $this->tracksMisses) {
            return null;
        }

        $context = coroutine_context();
        $misses = $context->findLocal($this->missesKey);

        if ($misses === null && $create) {
            $context->set($this->missesKey, $misses = new BoundedMap(self::MISSES_PER_COROUTINE));
        }

        return $misses;
    }

    private function sweepLocks(): void
    {
        if (count($this->locks) < $this->lockSweepAt) {
            return;
        }

        $this->locks = array_filter(
            $this->locks,
            static fn (array $lock): bool => $lock['expiresAt'] === null || $lock['expiresAt']->isFuture(),
        );

        $this->lockSweepAt = max(self::LOCK_SWEEP_MINIMUM, 2 * count($this->locks));
    }

    private function now(): float
    {
        return Carbon::now()->getPreciseTimestamp(3) / 1000;
    }
}
