<?php

namespace Spawn\Laravel\Cache;

/**
 * When each key of a {@see LocalStore} was last invalidated, on a clock that counts invalidations.
 *
 * It answers for the latest `$limit` keys; about the older ones it knows only when the newest of
 * them was invalidated, and takes that for all.
 *
 * @internal
 */
final class InvalidationLog
{
    private int $clock = 0;

    /** @var BoundedMap<int> */
    private readonly BoundedMap $keys;

    /** The clock of the last flush, or of the newest record given up. */
    private int $floor = 0;

    public function __construct(int $limit)
    {
        $this->keys = new BoundedMap($limit);
    }

    public function now(): int
    {
        return $this->clock;
    }

    public function record(string $key): void
    {
        $this->floor = $this->keys->put($key, ++$this->clock) ?? $this->floor;
    }

    public function recordAll(): void
    {
        $this->keys->clear();
        $this->floor = ++$this->clock;
    }

    public function isSince(string $key, int $clock): bool
    {
        return $clock < ($this->keys->peek($key) ?? $this->floor);
    }
}
