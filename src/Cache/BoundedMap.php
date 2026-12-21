<?php

namespace Spawn\Laravel\Cache;

/**
 * A map of at most `$limit` entries that gives up the least recently used one to take another.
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

    /** @var array<array-key, T> */
    private array $values = [];

    /** @var array<array-key, int>  the number of each key's last use */
    private array $usedAt = [];

    /** @var array<int, array-key>  the same, by number; one that was used again leaves a gap */
    private array $keys = [];

    /** No key has a number below this one. */
    private int $oldest = 0;

    private int $next = 0;

    public function __construct(private readonly int $limit)
    {
    }

    /**
     * The entry's value, which does not count as a use.
     *
     * @return T|null
     */
    public function peek(string $key): mixed
    {
        return $this->values[$key] ?? null;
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
     * @return T|null  the value of the entry given up for this one
     */
    public function put(string $key, mixed $value): mixed
    {
        if (isset($this->usedAt[$key])) {
            $this->values[$key] = $value;
            $this->markUsed($key);

            return null;
        }

        $evicted = count($this->values) >= $this->limit ? $this->removeOldest() : null;

        $this->values[$key] = $value;
        $this->keys[$this->next] = $key;
        $this->usedAt[$key] = $this->next++;

        return $evicted;
    }

    /**
     * @return T|null  the value the entry had
     */
    public function remove(string $key): mixed
    {
        $value = $this->values[$key] ?? null;

        if ($value !== null) {
            unset($this->keys[$this->usedAt[$key]], $this->usedAt[$key], $this->values[$key]);
        }

        return $value;
    }

    public function clear(): void
    {
        $this->values = $this->usedAt = $this->keys = [];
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
