<?php

namespace Spawn\Laravel\Cache;

use Async\SharedTable;
use Illuminate\Cache\Lock;

/**
 * A lock among all workers of the process: a row of a table that only one of them can add.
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
        if ($this->locks->add($this->key, ['owner' => $this->owner], self::ttl($this->seconds))) {
            return true;
        }

        if ($this->locks->count() >= $this->locks->getSize() && ! $this->locks->exists($this->key)) {
            // Nobody holds it, and it cannot be given all the same: the caller would believe it is alone.
            error_log("[async] lock '{$this->name}' was refused: the cache store has no room for more locks than "
                .$this->locks->getSize().", see 'max_locks'");
        }

        return false;
    }

    public function refresh($seconds = null)
    {
        return $this->locks->cmpset($this->key, ['owner' => $this->owner], [], self::ttl($seconds ?? $this->seconds));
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
        $owner = $this->locks->get($this->key, 'owner');

        return $owner === false ? null : $owner;
    }

    /** 0 is for ever, for Laravel and the table alike; a time that is already over must not become that. */
    private static function ttl(int|float $seconds): float
    {
        return $seconds == 0 ? 0.0 : max(1e-6, min((float) $seconds, 1e9));
    }
}
