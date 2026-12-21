<?php

namespace Spawn\Laravel\Cache;

use Async\SharedTable;
use Illuminate\Cache\RetrievesMultipleKeys;
use Illuminate\Contracts\Cache\CanFlushLocks;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\Store;
use ReflectionReference;

use function Async\coroutine_context;

/**
 * A cache in the memory of the process, shared by all workers of a server and every request of theirs.
 *
 * The opposite of {@see AsyncArrayStore}, which belongs to one request. The values are in an
 * {@see SharedTable}, serialized, because an object lives in one thread. What a worker has read it
 * also keeps as built, and hands out for as long as the table says that the value is the same one:
 * such a read copies a number from the table instead of the value.
 *
 * It holds a fixed number of items and gives up one of those used longest ago to take another, so a
 * write does not fail for lack of room.
 *
 * The columns of an item:
 *  - kind: what the row is, one of the constants below;
 *  - number: the value of a NUMBER, so that increment() is one step of the table;
 *  - value: any other value, serialized;
 *  - version: another random number for each value written, by which a worker knows its copy is current;
 *  - forgotten: when the key was last forgotten. A write leaves it, see {@see put()};
 *  - used: when the item was last used, to within 10 ms.
 * Times are hrtime(), one clock for all threads.
 */
final class LocalStore implements CanFlushLocks, LockProvider, Store
{
    use RetrievesMultipleKeys;

    /** Zero on purpose: incr() of the table makes a missing row with nothing but the number. */
    private const NUMBER = 0;
    private const SERIALIZED = 1;

    /** No value: the row remembers that the key was forgotten, or holds one that is not to be seen yet. */
    private const FORGOTTEN = 2;

    /** Seconds such a row lives: a value takes less to make, or is stored without the check in put(). */
    private const FORGOTTEN_TTL = 300;

    /** How a worker keeps a value it has read: as it is, as a template of copies, serialized, or not yet at all. */
    private const AS_IS = 0;
    private const TEMPLATE = 1;
    private const STRING = 2;
    private const SEEN_ONCE = 3;

    /** How exact the time of use is, in nanoseconds: a hit writes to the table no more often than this. */
    private const USE_PRECISION = 10_000_000;

    /** How many items are looked at to give up the one of them used longest ago. */
    private const EVICTION_SAMPLE = 8;

    /** How often an operation starts over because another worker was faster. */
    private const ATTEMPTS = 1000;

    /** How many missed keys one coroutine is remembered by, so that a long-lived one cannot collect them. Older ones are unguarded. */
    private const MISSES_PER_COROUTINE = 1000;

    private static int $nextId = 0;

    private readonly SharedTable $items;

    private readonly SharedTable $locks;

    /** One row, `all`: when all keys were last forgotten. */
    private readonly SharedTable $marks;

    private readonly int $maxBytes;

    /** @var BoundedMap<array{version: int, kept: int, value: mixed, used: int}>  what this worker has read */
    private readonly BoundedMap $read;

    private readonly string $missesKey;

    private readonly bool $tracksMisses;

    private bool $sizeReported = false;

    /**
     * @param  array{items: SharedTable, locks: SharedTable, marks: SharedTable, maxBytes: int}  $tables  see {@see LocalTables}
     * @param  bool  $storesNothing  switch the cache off; locks work on
     * @param  int  $workerItems  how many items each worker also keeps as built
     */
    public function __construct(array $tables, private readonly bool $storesNothing = false, int $workerItems = 200)
    {
        ['items' => $this->items, 'locks' => $this->locks, 'marks' => $this->marks, 'maxBytes' => $this->maxBytes] = $tables;

        $this->read = new BoundedMap(max(1, $workerItems));
        $this->missesKey = 'spawn.cache.local.misses.'.(++self::$nextId);
        $this->tracksMisses = function_exists('Async\coroutine_context');
    }

    public function get($key)
    {
        // Before the table is looked at: a forget() from here on is one this read may have missed.
        $now = hrtime(true);
        $row = self::rowKey($key);
        $version = $this->items->get($row, 'version');

        if ($version === false) {
            $this->read->remove($row);

            return $this->missed($row, $now);
        }

        $own = $this->read->peek($row);

        if ($own === null || $own['version'] !== $version || $own['kept'] === self::SEEN_ONCE) {
            return $this->readItem($row, $now);
        }

        $this->read->markUsed($row);

        if ($now - $own['used'] > self::USE_PRECISION) {
            $this->items->update($row, ['used' => $now]);
            $own['used'] = $now;
            $this->read->put($row, $own);
        }

        if ($own['value'] === null) {
            return $this->missed($row, $now);
        }

        // Last: a class's own __unserialize() may suspend.
        return self::built($own);
    }

    /**
     * Store an item, unless this coroutine missed the key and the key was forgotten since, by any
     * worker: the value was then read from a source that has changed, and storing it would undo the
     * forget(). A value too large for the table, or with an object that another store refused to
     * build, is not stored either, and the item it was to replace goes.
     *
     * False says the value was not stored.
     */
    public function put($key, $value, $seconds)
    {
        // First: a class's own __serialize() may suspend, and the key be forgotten meanwhile.
        $columns = $this->columns($key, $value);
        $row = self::rowKey($key);
        $missedAt = $this->misses()?->remove($row);

        if ($columns === null) {
            $this->items->del($row);

            return false;
        }

        if ($missedAt === null) {
            return $this->write($row, $columns, $seconds);
        }

        // Written unseen first: a forget() that comes before it is found below, and one that comes
        // after it changes the version, so the last step fails.
        if ($this->forgottenSince($row, $missedAt)
            || ! $this->write($row, ['kind' => self::FORGOTTEN] + $columns, $seconds)) {
            return false;
        }

        $unseen = ['kind' => self::FORGOTTEN, 'version' => $columns['version']];

        if (! $this->forgottenSince($row, $missedAt)) {
            return $this->items->cmpset($row, $unseen, ['kind' => $columns['kind']]);
        }

        if ($this->items->cmpset($row, $unseen, self::noValue())) {
            $this->items->expire($row, self::FORGOTTEN_TTL);
        }

        return false;
    }

    /**
     * Store an item if the key has none. Of all requests of all workers exactly one succeeds.
     */
    public function add(string $key, mixed $value, int $seconds): bool
    {
        $columns = $this->columns($key, $value);

        return $columns !== null && $this->addRow(self::rowKey($key), $columns, $seconds);
    }

    public function increment($key, $value = 1)
    {
        if ($this->storesNothing) {
            return $value;
        }

        $row = self::rowKey($key);

        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            $item = $this->items->get($row);

            if ($item === false || $item['kind'] === self::FORGOTTEN) {
                if ($this->addRow($row, $this->columns($key, $value) ?? [], 0)) {
                    return $value;
                }

                continue;
            }

            if ($item['kind'] === self::NUMBER && is_int($value)) {
                $sum = $this->items->incr($row, 'number', $value);

                if ($sum !== false) {
                    $this->markUsed($row, $item['used']);

                    return $sum;
                }

                continue;
            }

            $sum = (int) ($item['kind'] === self::NUMBER ? $item['number'] : unserialize($item['value'])) + $value;
            $expected = ['kind' => $item['kind'], 'number' => $item['number'], 'version' => $item['version']];

            if ($this->items->cmpset($row, $expected, $this->columns($key, $sum) ?? [])) {
                return $sum;
            }
        }

        return false;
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
        $row = self::rowKey($key);

        return $this->holds($row) && $this->items->expire($row, max(0, $seconds));
    }

    public function forget($key)
    {
        $row = self::rowKey($key);
        $existed = $this->holds($row);
        $now = hrtime(true);

        if (! $this->items->set($row, ['forgotten' => $now, 'used' => $now] + self::noValue(), self::FORGOTTEN_TTL)) {
            // A full table has no row to say it with. No item is given up for that: all keys count as forgotten.
            $this->markAllForgotten($now);
        }

        $this->read->remove($row);

        // What this coroutine stores next was made after its own forget().
        $this->recordMiss($row, hrtime(true));

        return $existed;
    }

    public function flush()
    {
        $this->markAllForgotten(hrtime(true));
        $this->items->clear();
        $this->read->clear();
        $this->misses()?->clear();

        return true;
    }

    public function getPrefix()
    {
        // The memory is this store's alone, so there is nobody to keep keys apart from.
        return '';
    }

    public function lock($name, $seconds = 0, $owner = null)
    {
        return new SharedLock($this->locks, self::rowKey($name), $name, $seconds, $owner);
    }

    public function restoreLock($name, $owner)
    {
        return $this->lock($name, 0, $owner);
    }

    public function flushLocks(): bool
    {
        $this->locks->clear();

        return true;
    }

    public function hasSeparateLockStore(): bool
    {
        return true;
    }

    /**
     * The table takes keys of 1 to 63 bytes. The first byte keeps a short key from being the hash
     * of a long one.
     */
    private static function rowKey(string $key): string
    {
        return strlen($key) < 63 ? '='.$key : '#'.hash('sha256', $key, true);
    }

    /**
     * Read the value itself from the table.
     */
    private function readItem(string $row, int $now): mixed
    {
        $item = $this->items->get($row);

        if ($item === false || $item['kind'] === self::FORGOTTEN) {
            $this->read->remove($row);

            return $this->missed($row, $now);
        }

        $this->markUsed($row, $item['used'], $now);

        if ($item['kind'] === self::NUMBER) {
            return $item['number'];
        }

        $own = ['version' => $item['version'], 'kept' => self::SEEN_ONCE, 'value' => true, 'used' => $now];
        $before = $this->read->peek($row);

        // Read again, so the work of making a template will pay.
        if ($before !== null && $before['version'] === $item['version']) {
            $template = ObjectTemplate::ofSerialized($item['value']);
            $own['kept'] = $template === null ? self::STRING : self::TEMPLATE;
            $own['value'] = $template ?? $item['value'];
            $this->read->put($row, $own);

            return self::built($own);
        }

        $value = unserialize($item['value']);

        if (! self::isShared($value)) {
            $own['kept'] = self::AS_IS;
            $own['value'] = $value;
        }

        $this->read->put($row, $own);

        return $value ?? $this->missed($row, $now);
    }

    /**
     * @param  array{version: int, kept: int, value: mixed, used: int}  $own
     */
    private static function built(array $own): mixed
    {
        return match ($own['kept']) {
            self::AS_IS => $own['value'],
            self::TEMPLATE => $own['value']->copy(),
            self::STRING => unserialize($own['value']),
        };
    }

    /**
     * What the table is to hold for a value, null when it cannot.
     *
     * @return array<string, int|string>|null
     */
    private function columns(string $key, mixed $value): ?array
    {
        if ($this->storesNothing) {
            return null;
        }

        $columns = ['kind' => self::NUMBER, 'number' => 0, 'value' => '', 'version' => random_int(1, PHP_INT_MAX), 'used' => hrtime(true)];

        if (is_int($value)) {
            $columns['number'] = $value;

            return $columns;
        }

        $columns['kind'] = self::SERIALIZED;
        $columns['value'] = serialize($value);

        // After serialize(), which is what fills in a lazy object.
        if ((is_object($value) || is_array($value)) && self::holdsRefused($value)) {
            return null;
        }

        if (strlen($columns['value']) > $this->maxBytes) {
            if (! $this->sizeReported) {
                $this->sizeReported = true;
                error_log("[async] a value of ".strlen($columns['value'])." bytes for the key '{$key}' was not cached: the store "
                    ."takes {$this->maxBytes}, see 'max_bytes'. Further ones are not reported");
            }

            return null;
        }

        return $columns;
    }

    /**
     * @return array<string, int|string>
     */
    private static function noValue(): array
    {
        return ['kind' => self::FORGOTTEN, 'number' => 0, 'value' => '', 'version' => 0];
    }

    /**
     * @param  array<string, int|string>  $columns
     */
    private function write(string $row, array $columns, int $seconds): bool
    {
        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            if ($this->items->set($row, $columns, max(0, $seconds))) {
                return true;
            }

            $this->makeRoom();
        }

        return false;
    }

    /**
     * @param  array<string, int|string>  $columns
     */
    private function addRow(string $row, array $columns, int $seconds): bool
    {
        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            if ($this->items->add($row, $columns, max(0, $seconds))) {
                return true;
            }

            $kind = $this->items->get($row, 'kind');

            if ($kind === false) {
                $this->makeRoom();
            } elseif ($kind !== self::FORGOTTEN) {
                return false;
            } elseif ($this->items->cmpset($row, ['kind' => self::FORGOTTEN], $columns)) {
                $this->items->expire($row, max(0, $seconds));

                return true;
            }
        }

        return false;
    }

    /**
     * Give up the item used longest ago among the next few of the table. Their order has nothing to
     * do with their age, so that is one of the oldest, and nobody has to keep all of them sorted.
     */
    private function makeRoom(): void
    {
        $oldest = null;
        $row = '';

        for ($seen = 0; $seen < self::EVICTION_SAMPLE; $seen++) {
            // The place of these methods is this worker's own and is kept from one call to the next.
            $this->items->next();

            if (! $this->items->valid()) {
                $this->items->rewind();

                if (! $this->items->valid()) {
                    return;
                }
            }

            $item = $this->items->current();

            if ($oldest === null || $item['used'] < $oldest['used']) {
                $oldest = $item;
                $row = $this->items->key();
            }
        }

        // Unless it was used or written meanwhile.
        if ($this->items->cmpdel($row, ['used' => $oldest['used'], 'version' => $oldest['version'], 'forgotten' => $oldest['forgotten']])
            && $oldest['forgotten'] !== 0) {
            $this->markAllForgotten($oldest['forgotten']);
        }
    }

    private function holds(string $row): bool
    {
        $kind = $this->items->get($row, 'kind');

        return $kind !== false && $kind !== self::FORGOTTEN;
    }

    private function markUsed(string $row, int $usedAt, ?int $now = null): void
    {
        $now ??= hrtime(true);

        if ($now - $usedAt > self::USE_PRECISION) {
            $this->items->update($row, ['used' => $now]);
        }
    }

    private function forgottenSince(string $row, int $time): bool
    {
        return $this->items->get($row, 'forgotten') > $time || $this->marks->get('all', 'forgotten') > $time;
    }

    /** Take every key for forgotten at that time, unless they were later. */
    private function markAllForgotten(int $time): void
    {
        while (! $this->marks->add('all', ['forgotten' => $time])) {
            $before = $this->marks->get('all', 'forgotten');

            if ($before >= $time || $this->marks->cmpset('all', ['forgotten' => $before], ['forgotten' => $time])) {
                return;
            }
        }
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

    /** @return null */
    private function missed(string $row, int $now): mixed
    {
        $this->recordMiss($row, $now);

        return null;
    }

    private function recordMiss(string $row, int $now): void
    {
        $this->misses(create: true)?->put($row, $now);
    }

    /**
     * The keys the calling coroutine looked up and did not find, each with the time of that.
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
}
