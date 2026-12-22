<?php

namespace Spawn\Laravel\Cache;

use Async\SharedTable;
use Illuminate\Contracts\Config\Repository;
use RuntimeException;

/**
 * The tables behind the `local` cache stores of an application.
 *
 * A table reaches a worker thread only with the closure the thread starts with, so a server of
 * several workers makes the tables first and hands them over with {@see all()} and {@see adopt()}.
 * Anywhere else an application makes its own on first use.
 *
 * @internal
 *
 * @phpstan-type Tables array{items: SharedTable, locks: SharedTable, forgets: SharedTable, maxBytes: int}
 */
final class LocalTables
{
    private const MAX_ITEMS = 1000;
    private const MAX_BYTES = 65536;
    private const MAX_LOCKS = 1000;

    /** How many groups the keys are counted in when they are forgotten. */
    public const GROUPS = 1022;

    /** The longest owner of a lock, in bytes. */
    public const OWNER_BYTES = 255;

    /** @var array<string, Tables>|null  what the server handed to this thread, null outside its workers */
    private static ?array $adopted = null;

    /** Whether this worker has had no request yet, when those before a reload may still serve and store. */
    private static bool $booting = false;

    /** Whether this worker has emptied the cache as it leaves: what it stored now would stay there. */
    private static bool $left = false;

    /** @var array<string, Tables>  by name and size */
    private array $made = [];

    /**
     * Take the tables of the server. Called in a new worker before it has an application.
     *
     * @param  array<string, Tables>  $tables
     */
    public static function adopt(array $tables): void
    {
        self::$adopted = $tables;
        self::$booting = true;

        // What a worker stored was made by its code, so it goes with the worker. The server cancels what
        // is left of a worker before it takes it for gone, and starts to serve with the new ones only
        // when all of those before a reload are.
        \Async\spawn(static function () use ($tables): void {
            try {
                while (true) {
                    \Async\delay(3_600_000);
                }
            } finally {
                // First, and for good: whatever else runs in this worker is cancelled after this coroutine and
                // may store as it ends, and so may destructors and shutdown functions, when new workers serve.
                self::$left = true;

                foreach ($tables as $each) {
                    (new LocalStore($each))->flush();
                }
            }
        });
    }

    /**
     * Called with each request: the first one comes when all workers before a reload are gone. Until
     * then the stores of a new worker find nothing, since what is there may be of the code before.
     */
    public static function booted(): void
    {
        self::$booting = false;
    }

    /** Whether the stores of this worker find and keep nothing now. */
    public static function closed(): bool
    {
        return self::$booting || self::$left;
    }

    /** The first form of the class had no eviction. */
    public static function available(): bool
    {
        return class_exists(SharedTable::class)
            && (new \ReflectionMethod(SharedTable::class, 'create'))->getNumberOfParameters() > 0;
    }

    /**
     * The tables of every `local` store in the configuration, by the store's name.
     *
     * @return array<string, Tables>
     */
    public function all(Repository $config): array
    {
        if (! self::available()) {
            return [];
        }

        $tables = [];

        foreach ($config->get('cache.stores', []) as $name => $store) {
            if (($store['driver'] ?? null) === 'local') {
                $tables[$name] = $this->of($name, $store);
            }
        }

        return $tables;
    }

    /**
     * @param  array<string, mixed>  $config  an entry of `cache.stores`
     * @return Tables
     */
    public function of(string $store, array $config): array
    {
        // A store that is switched off has locks all the same.
        $maxItems = max(1, (int) ($config['max_items'] ?? self::MAX_ITEMS));
        $maxBytes = (int) ($config['max_value_bytes'] ?? self::MAX_BYTES);

        if (isset(self::$adopted[$store])) {
            $adopted = self::$adopted[$store];

            if ($adopted['items']->getSize() !== $maxItems || $adopted['maxBytes'] !== $maxBytes) {
                error_log("[async] cache store '{$store}' keeps the size it had when the server started; a new one takes a restart");
            }

            return $adopted;
        }

        // Cache::build() gives every store one name.
        $key = "{$store}:{$maxItems}:{$maxBytes}";

        if (isset($this->made[$key])) {
            return $this->made[$key];
        }

        $this->made[$key] = self::make($maxItems, $maxBytes, (int) ($config['max_locks'] ?? self::MAX_LOCKS));

        if (self::$adopted !== null) {
            error_log("[async] cache store '{$store}' was not in the configuration when the server started, so each "
                .'worker has one of its own until a restart');
        }

        return $this->made[$key];
    }

    /**
     * @return Tables
     */
    public static function make(int $maxItems = self::MAX_ITEMS, int $maxBytes = self::MAX_BYTES, int $maxLocks = self::MAX_LOCKS): array
    {
        if (! self::available()) {
            throw new RuntimeException('The local cache driver needs Async\SharedTable with eviction, which this build of TrueAsync does not have. Update TrueAsync, or give the store another driver.');
        }

        // What each column is for is said in LocalStore.
        $items = new SharedTable($maxItems);
        $items->column('kind', SharedTable::TYPE_INT);
        $items->column('number', SharedTable::TYPE_INT);
        $items->column('version', SharedTable::TYPE_INT);
        $items->column('value', SharedTable::TYPE_STRING, max(1, $maxBytes));
        $items->create(evict: true);

        // Without eviction, as any table of what must not vanish.
        $locks = new SharedTable(max(1, $maxLocks));
        $locks->column('owner', SharedTable::TYPE_STRING, self::OWNER_BYTES);
        $locks->create();

        $forgets = new SharedTable(self::GROUPS + 1);
        $forgets->column('n', SharedTable::TYPE_INT);
        $forgets->create();

        return ['items' => $items, 'locks' => $locks, 'forgets' => $forgets, 'maxBytes' => $maxBytes];
    }
}
