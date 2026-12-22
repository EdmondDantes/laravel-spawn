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
 * It holds a fixed number of items, and the table gives up one not used lately to take another, so a
 * write does not fail for lack of room.
 *
 * The columns of an item:
 *  - kind: what the row is, one of the constants below;
 *  - number: the value of a NUMBER, so that increment() is one step of the table;
 *  - value: any other value, serialized;
 *  - version: another random number for each value written, by which a worker knows its copy is current.
 * A value that takes the place of one already there after a look at it names the version it replaces,
 * so of two workers one wins and the other looks again.
 */
final class LocalStore implements CanFlushLocks, LockProvider, Store
{
    use RetrievesMultipleKeys;

    /** Zero on purpose: incr() of the table makes a missing row with nothing but the number, and its version is 0. */
    private const NUMBER = 0;
    private const SERIALIZED = 1;

    /** A value being stored that is not to be seen yet, see put(). */
    private const UNSEEN = 2;

    /** How a worker keeps a value it has read: as it is, as a template of copies, serialized, or not yet at all. */
    private const AS_IS = 0;
    private const TEMPLATE = 1;
    private const STRING = 2;
    private const SEEN_ONCE = 3;

    /** What an entry of a worker's own weighs besides its value. */
    private const ENTRY_BYTES = 100;

    /** How often an operation starts over because another worker was faster. */
    private const ATTEMPTS = 1000;

    /** How many missed keys one coroutine is remembered by, so that a long-lived one cannot collect them. Older ones are unguarded. */
    private const MISSES_PER_COROUTINE = 1000;

    private static int $nextId = 0;

    private readonly SharedTable $items;

    private readonly SharedTable $locks;

    /** How often the keys of each of a fixed number of groups were forgotten, and `all` of them. */
    private readonly SharedTable $forgets;

    private readonly int $maxBytes;

    /** @var BoundedMap<array{version: int, kept: int, value: mixed}>  what this worker has read */
    private readonly BoundedMap $read;

    private readonly string $missesKey;

    private readonly bool $tracksMisses;

    private bool $sizeReported = false;

    /**
     * @param  array{items: SharedTable, locks: SharedTable, forgets: SharedTable, maxBytes: int}  $tables  see {@see LocalTables}
     * @param  bool  $storesNothing  switch the cache off; locks work on
     * @param  int  $workerBytes  how much of the items each worker also keeps as built, by their size in the table
     */
    public function __construct(array $tables, private readonly bool $storesNothing = false, int $workerBytes = 4_194_304)
    {
        ['items' => $this->items, 'locks' => $this->locks, 'forgets' => $this->forgets, 'maxBytes' => $this->maxBytes] = $tables;

        // No more entries than the table has rows: any more would be of items that are gone.
        $this->read = new BoundedMap(max(1, $workerBytes), $this->items->getSize());
        $this->missesKey = 'spawn.cache.local.misses.'.(++self::$nextId);
        $this->tracksMisses = function_exists('Async\coroutine_context');
    }

    public function get($key)
    {
        $row = self::rowKey($key);
        $version = LocalTables::closed() ? false : $this->items->get($row, 'version');

        if ($version === false) {
            $this->read->remove($row);

            return $this->missed($row);
        }

        $own = $this->read->peek($row);

        if ($own === null || $own['version'] !== $version || $own['kept'] === self::SEEN_ONCE) {
            return $this->readItem($row);
        }

        $this->read->markUsed($row);

        if ($own['value'] === null) {
            return $this->missed($row);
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
        $before = $this->misses()?->remove($row);

        if ($columns === null) {
            // A worker that boots or leaves does not touch what the serving ones have.
            LocalTables::closed() || $this->items->del($row);

            return false;
        }

        return $before === null
            ? $this->items->set($row, $columns, self::ttl($seconds)) && $this->startUsed($row)
            : $this->writeUnlessForgotten($row, $columns, self::ttl($seconds), $before);
    }

    /**
     * Store an item if the key has none. Of all requests of all workers exactly one succeeds.
     */
    public function add(string $key, mixed $value, int $seconds): bool
    {
        $columns = $this->columns($key, $value);

        return $columns !== null && $this->addRow(self::rowKey($key), $columns, self::ttl($seconds));
    }

    public function increment($key, $value = 1)
    {
        if ($this->storesNothing || LocalTables::closed()) {
            return $value;
        }

        $row = self::rowKey($key);

        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            $item = $this->items->get($row);

            if (! self::isThere($item)) {
                if ($this->addRow($row, $this->columns($key, $value) ?? [], 0)) {
                    return $value;
                }

                continue;
            }

            if ($item['kind'] === self::NUMBER && is_int($value)) {
                return $this->items->incr($row, 'number', $value);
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
        if (LocalTables::closed()) {
            return false;
        }

        $row = self::rowKey($key);

        do {
            $kind = $this->items->get($row, 'kind');

            if ($kind === false || $kind === self::UNSEEN) {
                return false;
            }
        } while (! $this->items->cmpset($row, ['kind' => $kind], [], self::ttl($seconds)));

        return true;
    }

    public function forget($key)
    {
        $row = self::rowKey($key);
        $this->countForget(self::group($row));
        // What this coroutine stores next was made after its own forget().
        $this->misses(create: true)?->put($row, $this->forgets($row));
        $this->read->remove($row);

        return self::isThere($this->items->getdel($row));
    }

    public function flush()
    {
        $this->countForget('all');
        $this->items->clear();
        $this->read->clear();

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
    private function readItem(string $row): mixed
    {
        $item = $this->items->get($row);

        if (! self::isThere($item)) {
            $this->read->remove($row);

            return $this->missed($row);
        }

        if ($item['kind'] === self::NUMBER) {
            return $item['number'];
        }

        $own = ['version' => $item['version'], 'kept' => self::SEEN_ONCE, 'value' => true];
        $before = $this->read->peek($row);

        // Read again, so the work of making a template will pay.
        if ($before !== null && $before['version'] === $item['version']) {
            $template = ObjectTemplate::ofSerialized($item['value']);
            $own['kept'] = $template === null ? self::STRING : self::TEMPLATE;
            $own['value'] = $template ?? $item['value'];
            $this->read->put($row, $own, self::ENTRY_BYTES + strlen($item['value']));

            return self::built($own);
        }

        $value = unserialize($item['value']);

        if (! self::isShared($value)) {
            $own['kept'] = self::AS_IS;
            $own['value'] = $value;
        }

        $this->read->put($row, $own, self::ENTRY_BYTES + ($own['kept'] === self::SEEN_ONCE ? 0 : strlen($item['value'])));

        return $value ?? $this->missed($row);
    }

    /**
     * @param  array{version: int, kept: int, value: mixed}  $own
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
        if ($this->storesNothing || LocalTables::closed()) {
            return null;
        }

        $columns = ['kind' => self::NUMBER, 'number' => 0, 'value' => '', 'version' => random_int(1, PHP_INT_MAX)];

        if (is_int($value)) {
            $columns['number'] = $value;

            return $columns;
        }

        $columns['kind'] = self::SERIALIZED;
        $columns['value'] = serialize($value);

        // After serialize(), which is what fills in a lazy object, and may suspend until the worker leaves.
        if (LocalTables::closed() || (str_contains($columns['value'], 'O:') && self::holdsRefused($value))) {
            return null;
        }

        if (strlen($columns['value']) > $this->maxBytes) {
            if (! $this->sizeReported) {
                $this->sizeReported = true;
                error_log("[async] a value of ".strlen($columns['value'])." bytes for the key '{$key}' was not cached: the store "
                    ."takes {$this->maxBytes}, see 'max_value_bytes'. Further ones are not reported");
            }

            return null;
        }

        return $columns;
    }

    private static function ttl(int $seconds): int
    {
        return max(0, $seconds);
    }

    /**
     * Whether a row has a value that is to be seen.
     *
     * @param  array<string, int|string>|false  $item
     */
    private static function isThere(array|false $item): bool
    {
        return $item !== false && $item['kind'] !== self::UNSEEN;
    }

    /**
     * Write a row if no forget() of the key has been counted since `$before`.
     *
     * A forget() counts first and deletes then. So one that is not counted yet when it is looked for
     * here deletes the row later, and with it the version the last step names.
     *
     * @param  array<string, int|string>  $columns
     */
    private function writeUnlessForgotten(string $row, array $columns, int $ttl, int $before): bool
    {
        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            $item = $this->items->get($row);

            // There is no row to delete yet: one that nobody sees is put there first.
            if ($item === false) {
                // Nothing is given up for a value that will be refused.
                if ($before !== $this->forgets($row)) {
                    return false;
                }

                $item = ['kind' => self::UNSEEN] + $columns;

                if (! $this->items->add($row, $item, $ttl)) {
                    continue;
                }
            }

            $expected = ['version' => $item['version'], 'kind' => $item['kind']];

            if ($before !== $this->forgets($row)) {
                // Not a value somebody has stored since.
                $item['kind'] === self::UNSEEN && $this->items->cmpdel($row, $expected);

                return false;
            }

            // Of one's own unseen row only that changes: an increment() may have come upon it.
            $changes = $item['version'] === $columns['version'] ? ['kind' => $columns['kind']] : $columns;

            if ($this->items->cmpset($row, $expected, $changes, $ttl)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param  array<string, int|string>  $columns
     */
    private function addRow(string $row, array $columns, int $ttl): bool
    {
        for ($attempt = 0; $attempt < self::ATTEMPTS; $attempt++) {
            if ($this->items->add($row, $columns, $ttl)
                || $this->items->cmpset($row, ['kind' => self::UNSEEN], $columns, $ttl)) {
                return $this->startUsed($row);
            }

            $kind = $this->items->get($row, 'kind');

            if ($kind !== false && $kind !== self::UNSEEN) {
                return false;
            }
        }

        return false;
    }

    /**
     * The table takes a new row for unused until it is looked at, and gives up unused ones first. A
     * value that follows a miss stays so, because it can be made again; a flag, a token or a counter
     * cannot, and is looked at here.
     */
    private function startUsed(string $row): bool
    {
        $this->items->exists($row);

        return true;
    }

    /** A number that every forget() of the key or of all keys changes, but for those of the calling coroutine. */
    private function forgets(string $row): int
    {
        $group = self::group($row);
        $own = $this->misses();

        return $this->forgets->get($group, 'n') + $this->forgets->get('all', 'n') - ($own?->peek($group) ?? 0) - ($own?->peek('all') ?? 0);
    }

    private function countForget(string $group): void
    {
        $this->forgets->incr($group, 'n');
        $own = $this->misses(create: true);
        $own?->put($group, ($own->peek($group) ?? 0) + 1);
    }

    /** Keys share a counter: one key's forget() may cost another a value just being made, which is made again. */
    private static function group(string $row): string
    {
        return 'g'.crc32($row) % LocalTables::GROUPS;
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
    private function missed(string $row): mixed
    {
        // The caller reads its source after this, so a forget() already counted is no danger to it.
        $this->misses(create: true)?->put($row, $this->forgets($row));

        return null;
    }

    /**
     * The keys the calling coroutine looked up and did not find, each with its {@see forgets()} at that time.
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
