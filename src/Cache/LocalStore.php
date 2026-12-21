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

    /** How many missed keys one coroutine is remembered by, so that a long-lived one cannot collect them. Older ones are unguarded. */
    private const MISSES_PER_COROUTINE = 1000;

    /** How an item's value is kept: as it is, as a template of copies, or serialized. */
    private const AS_IS = 0;
    private const TEMPLATE = 1;
    private const SERIALIZED = 2;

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

    /** @var BoundedMap<array{value: mixed, kept: int, expiresAt: float|int}> */
    private readonly BoundedMap $items;

    private readonly InvalidationLog $invalidations;

    /** With no room for a single item the cache is switched off. */
    private readonly bool $storesNothing;

    private bool $ownsChannel = true;

    private readonly string $missesKey;

    private readonly bool $tracksMisses;

    /**
     * @param  bool  $copiesObjects  give each reader copies of the objects in a value, so that no request
     *                               changes what another one reads
     */
    public function __construct(
        int $maxItems = 1000,
        private readonly bool $copiesObjects = true,
        private readonly ?InvalidationChannel $channel = null,
    ) {
        $this->storesNothing = $maxItems < 1;
        $this->items = new BoundedMap(max(1, $maxItems));
        $this->invalidations = new InvalidationLog(max(1, $maxItems));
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
        if ($this->ownsChannel) {
            $this->channel?->stop();
        }
    }

    /** Laravel clones the repository of a cache-based session. The clone shares its items and invalidations, and has locks of its own. */
    public function __clone()
    {
        $this->ownsChannel = false;
    }

    public function get($key)
    {
        $item = $this->live($key);

        if ($item === null) {
            $this->recordMiss($key);

            return null;
        }

        $this->items->markUsed($key);

        // remember() makes the value anew for a null that was stored, as for none.
        if ($item['value'] === null) {
            $this->recordMiss($key);
        }

        // For a store filled at boot, before the worker could listen.
        $this->channel?->listen();

        // Last: a class's own __unserialize() may suspend.
        return $this->read($item);
    }

    /**
     * Store an item, unless this coroutine missed the key and the key was invalidated since:
     * the value was then read from a source that has changed, and storing it would undo the
     * invalidation. A value with an object that another store refused to build is not stored either.
     * False says the value was not stored.
     */
    public function put($key, $value, $seconds)
    {
        if ($this->storesNothing) {
            return false;
        }

        // First: a class's own __serialize() may suspend, and the key be invalidated meanwhile.
        $item = $this->item($value, $this->expiration($seconds));

        if ($item === null) {
            return false;
        }

        $missedAt = $this->misses()?->remove($key);

        if ($missedAt !== null && $this->invalidations->isSince($key, $missedAt)) {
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
        if ($this->storesNothing) {
            return false;
        }

        $item = $this->item($value, $this->expiration($seconds));

        if ($item === null || $this->live($key) !== null) {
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

        $incremented = ((int) $this->read($item)) + $value;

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
        $this->recordMiss($key);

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
            // A queue worker runs every job in one coroutine: what one missed is not the next one's.
            $this->misses()?->clear();
        }
    }

    private function drop(string $key): void
    {
        $this->items->remove($key);
        $this->invalidations->record($key);
    }

    private function dropAll(): void
    {
        $this->items->clear();
        $this->invalidations->recordAll();
    }

    /**
     * @return array{value: mixed, kept: int, expiresAt: float|int}|null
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
     * @return array{value: mixed, kept: int, expiresAt: float|int}|null  null for a value not to be stored
     */
    private function item(mixed $value, float|int $expiresAt): ?array
    {
        $kept = self::AS_IS;

        if ($this->copiesObjects && self::isShared($value)) {
            $serialized = serialize($value);

            // Not before: serialize() is what fills in a lazy object.
            if (self::holdsRefused($value)) {
                return null;
            }

            $value = $serialized;
            $template = ObjectTemplate::ofSerialized($value);
            $value = $template ?? $value;
            $kept = $template === null ? self::SERIALIZED : self::TEMPLATE;
        }

        return ['value' => $value, 'kept' => $kept, 'expiresAt' => $expiresAt];
    }

    /**
     * @param  array{value: mixed, kept: int, expiresAt: float|int}  $item
     */
    private function read(array $item): mixed
    {
        return match ($item['kept']) {
            self::AS_IS => $item['value'],
            self::TEMPLATE => $item['value']->copy(),
            self::SERIALIZED => unserialize($item['value']),
        };
    }

    /**
     * @param  array{value: mixed, kept: int, expiresAt: float|int}  $item
     */
    private function write(string $key, array $item): void
    {
        if ($this->storesNothing) {
            return;
        }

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

    /**
     * Whether the value holds an object another store refused to build, as cache.serializable_classes
     * has it do: serialize() writes the name of its class, and unserialize() here would build it.
     *
     * @param  array<int, true>  $seen
     */
    private static function holdsRefused(mixed $value, array &$seen = []): bool
    {
        if (is_object($value)) {
            if ($value instanceof \__PHP_Incomplete_Class) {
                return true;
            }

            if ($value instanceof \UnitEnum || isset($seen[spl_object_id($value)])) {
                return false;
            }

            $seen[spl_object_id($value)] = true;
            $properties = get_mangled_object_vars($value);

            // PHP's containers keep their elements where only PHP's own __serialize() shows them.
            if ($value instanceof \Traversable) {
                for ($class = new \ReflectionClass($value); $class && ! $class->isInternal(); $class = $class->getParentClass());

                if ($class && $class->hasMethod('__serialize')) {
                    $properties = [$properties, $class->getMethod('__serialize')->invoke($value)];
                }
            }

            $value = $properties;
        }

        if (is_array($value)) {
            foreach ($value as $element) {
                if ((is_object($element) || is_array($element)) && self::holdsRefused($element, $seen)) {
                    return true;
                }
            }
        }

        return false;
    }

    private function recordMiss(string $key): void
    {
        $this->misses(create: true)?->put($key, $this->invalidations->now());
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
        // Carbon's clock costs more than the rest of a read, and only a test can have set it.
        return Carbon::hasTestNow() ? Carbon::now()->getPreciseTimestamp(3) / 1000 : microtime(true);
    }
}
