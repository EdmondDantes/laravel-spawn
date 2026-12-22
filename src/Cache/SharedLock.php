<?php

namespace Spawn\Laravel\Cache;

use Async\SharedTable;
use Illuminate\Cache\Lock;

/**
 * A lock among all workers of the process: a row of a table that only one of them can add.
 *
 * The row says itself until when it holds, by hrtime(), 0 for ever. With the table's own time to live
 * refresh() would take two steps, and could prolong the lock of whoever took it in between.
 */
final class SharedLock extends Lock
{
    /**
     * @param  string  $key  the row's key, which the store makes of the name
     */
    public function __construct(
        private readonly SharedTable $locks,
        private readonly string $key,
        string $name,
        int|float $seconds,
        ?string $owner = null,
    ) {
        parent::__construct($name, $seconds, $owner);

        if (strlen($this->owner) > LocalTables::OWNER_BYTES) {
            throw new \InvalidArgumentException('The owner of a lock takes at most '.LocalTables::OWNER_BYTES.' bytes.');
        }
    }

    public function acquire()
    {
        $columns = ['owner' => $this->owner, 'until' => self::until($this->seconds)];

        if ($this->locks->add($this->key, $columns)) {
            return true;
        }

        $held = $this->locks->get($this->key);

        if ($held !== false) {
            return ! self::holds($held) && $this->locks->cmpset($this->key, $held, $columns);
        }

        if ($this->locks->count() < $this->locks->getSize()) {
            // Released between the two looks.
            return $this->locks->add($this->key, $columns);
        }

        // No row is left. Locks whose time is over keep theirs until somebody needs it.
        foreach ($this->locks as $key => $row) {
            self::holds($row) || $this->locks->cmpdel($key, $row);
        }

        if ($this->locks->add($this->key, $columns)) {
            return true;
        }

        if (! $this->locks->exists($this->key) && $this->locks->count() >= $this->locks->getSize()) {
            // Nobody holds it, and it cannot be given all the same: the caller would believe it is alone.
            error_log("[async] lock '{$this->name}' was refused: the cache store has no room for more locks than "
                .$this->locks->getSize().", see 'max_locks'");
        }

        return false;
    }

    public function refresh($seconds = null)
    {
        $held = $this->locks->get($this->key);

        return $held !== false && $held['owner'] === $this->owner && self::holds($held)
            && $this->locks->cmpset($this->key, $held, ['until' => self::until($seconds ?? $this->seconds)]);
    }

    public function release()
    {
        return $this->locks->cmpdel($this->key, ['owner' => $this->owner]);
    }

    public function forceRelease()
    {
        $this->locks->del($this->key);
    }

    protected function getCurrentOwner()
    {
        $held = $this->locks->get($this->key);

        return $held !== false && self::holds($held) ? $held['owner'] : null;
    }

    private static function until(int|float $seconds): int
    {
        return $seconds == 0 ? 0 : hrtime(true) + (int) (min($seconds, 1e9) * 1e9);
    }

    /**
     * @param  array{owner: string, until: int}  $row
     */
    private static function holds(array $row): bool
    {
        return $row['until'] === 0 || hrtime(true) < $row['until'];
    }
}
