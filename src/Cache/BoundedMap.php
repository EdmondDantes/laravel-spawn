<?php

namespace Spawn\Laravel\Cache;

/**
 * A map of a limited weight and number of entries that gives up the least recently used entries to take another.
 *
 * Recency is a number per use rather than the order of a PHP array: finding the first element of
 * an array steps over every slot unset before it, so evicting from its head costs more the larger
 * the map is.
 *
 * @template T of mixed  never null, which stands for an absent entry
 *
 * @internal
 */
final class BoundedMap
{
    /** How many unused numbers in a row are stepped over before the next used one is searched for. */
    private const LONGEST_WALK = 64;

    /**
     * The values of every map, by the map's id. In a static property on purpose: the garbage
     * collector does not look into those, and it would otherwise walk every object of the cache
     * each time a request touched the map.
     *
     * @var array<int, array<array-key, mixed>>
     */
    private static array $values = [];

    private static int $nextId = 0;

    private readonly int $id;

    /** @var array<array-key, int>  the number of each key's last use */
    private array $usedAt = [];

    /** @var array<int, array-key>  the same, by number; one that was used again leaves a gap */
    private array $keys = [];

    /** @var array<array-key, int> */
    private array $weights = [];

    private int $weight = 0;

    /** No key has a number below this one. */
    private int $oldest = 0;

    private int $next = 0;

    public function __construct(private readonly int $limit, private readonly int $entries = PHP_INT_MAX)
    {
        $this->id = self::$nextId++;
        self::$values[$this->id] = [];
    }

    public function __destruct()
    {
        unset(self::$values[$this->id]);
    }

    private function __clone()
    {
    }

    /**
     * The entry's value, which does not count as a use.
     *
     * @return T|null
     */
    public function peek(string $key): mixed
    {
        return self::$values[$this->id][$key] ?? null;
    }

    /** Make an entry the last to be given up. */
    public function markUsed(string $key): void
    {
        unset($this->keys[$this->usedAt[$key]]);
        $this->keys[$this->next] = $key;
        $this->usedAt[$key] = $this->next++;
    }

    /**
     * @param  T  $value
     */
    public function put(string $key, mixed $value, int $weight = 1): void
    {
        // Held until the map is whole again: a destructor may use the map.
        $gone = [$this->remove($key)];

        while ($this->usedAt !== [] && ($this->weight + $weight > $this->limit || count($this->usedAt) >= $this->entries)) {
            $gone[] = $this->removeOldest();
        }

        self::$values[$this->id][$key] = $value;
        $this->keys[$this->next] = $key;
        $this->usedAt[$key] = $this->next++;
        $this->weights[$key] = $weight;
        $this->weight += $weight;
    }

    /** @param  T  $value  for the same entry */
    public function replace(string $key, mixed $value): void
    {
        self::$values[$this->id][$key] = $value;
    }

    /**
     * @return T|null  the value the entry had
     */
    public function remove(string $key): mixed
    {
        $value = self::$values[$this->id][$key] ?? null;

        if ($value !== null) {
            $this->weight -= $this->weights[$key];
            unset($this->keys[$this->usedAt[$key]], $this->usedAt[$key], $this->weights[$key], self::$values[$this->id][$key]);
        }

        return $value;
    }

    public function clear(): void
    {
        $removed = self::$values[$this->id];
        self::$values[$this->id] = $this->usedAt = $this->keys = $this->weights = [];
        $this->weight = 0;
        $this->oldest = $this->next;
    }

    /**
     * @return T
     */
    private function removeOldest(): mixed
    {
        for ($steps = 0; ! isset($this->keys[$this->oldest]); $steps++) {
            // Entries in constant use leave millions of numbers behind one that is not.
            $this->oldest = $steps < self::LONGEST_WALK ? $this->oldest + 1 : array_key_first($this->keys);
        }

        return $this->remove((string) $this->keys[$this->oldest++]);
    }
}
