<?php

namespace Spawn\Laravel\Cache;

use Async\Coroutine;
use Async\Scope;
use Closure;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\RedisManager;
use Redis;
use Throwable;

use function Async\delay;
use function Async\protect;

/**
 * Carries the invalidations of one {@see LocalStore} to the same store of every other worker,
 * container and CLI process, over Redis Pub/Sub.
 *
 * Pub/Sub keeps nothing for a subscriber that is away, so whatever could have been lost is
 * answered with a flush: the store is emptied each time the subscription starts to receive, and
 * a message Redis did not take is made up for with a flush of everyone once Redis answers. A
 * failure is never the caller's: the store goes on without the other processes.
 *
 * A message is the sender's id, one letter for what it says, and for a key the key's own bytes,
 * so no key can be taken for a flush.
 */
final class InvalidationChannel
{
    private const FORGET = 'k';
    private const FLUSH = 'a';
    private const PING = 'p';

    private const ID_LENGTH = 16;

    /** How often the subscription is checked while it is being set up, and once it receives. */
    private const PING_STARTING_MS = 50;
    private const PING_LISTENING_MS = 20_000;

    /** Seconds of silence after which the subscriber's link is dead: three pings lost. */
    private const READ_TIMEOUT = 60.0;

    /** How long a new subscription may stay silent before the log says so. */
    private const SILENCE_REPORTED_AFTER = 5.0;

    private const RECONNECT_MIN_MS = 250;
    private const RECONNECT_MAX_MS = 10_000;

    /** How long a failed publish keeps the next ones from trying, so a dead Redis costs one of them. */
    private const PUBLISH_PAUSE_SECONDS = 1.0;

    private readonly string $id;

    /** @var (Closure(?string): void)|null */
    private ?Closure $invalidate = null;

    private ?Scope $scope = null;

    private bool $listening = false;

    private bool $outageReported = false;

    /** Counts publishes that failed; not zero while the others are still owed a flush. */
    private int $owed = 0;

    private float $publishAgainAt = 0.0;

    /**
     * @param  Closure(): RedisManager  $redis
     * @param  string  $connection  a connection of `database.redis`
     * @param  Closure(): bool  $canListen  whether this process serves requests as coroutines
     */
    public function __construct(
        private readonly Closure $redis,
        private readonly string $connection,
        private readonly string $channel,
        private readonly Closure $canListen,
    ) {
        $this->id = bin2hex(random_bytes(self::ID_LENGTH / 2));
    }

    /**
     * @param  Closure(?string): void  $invalidate  takes the key to drop, null for all of them
     */
    public function onInvalidation(Closure $invalidate): void
    {
        $this->invalidate = $invalidate;
    }

    /**
     * @return bool  whether the others were told, or will be: a worker makes up for a message that
     *               failed, and a process about to exit cannot
     */
    public function publishForget(string $key): bool
    {
        return $this->publish(self::FORGET.$key);
    }

    /** @return bool  see {@see publishForget()} */
    public function publishFlush(): bool
    {
        return $this->publish(self::FLUSH);
    }

    /** Whether invalidations made by others are reaching this process now. */
    public function isListening(): bool
    {
        return $this->listening;
    }

    /**
     * Start receiving, once. The coroutines belong to a root scope of their own rather than to
     * the request that happened to come first.
     */
    public function listen(): void
    {
        if ($this->scope !== null || ! ($this->canListen)()) {
            return;
        }

        $scope = new Scope();

        // An exception nobody catches would shut the whole worker down. The next use of the store
        // starts the subscriber again.
        $scope->setExceptionHandler(function (Scope $scope, Coroutine $coroutine, Throwable $e): void {
            $this->reportOutage($e->getMessage());

            if ($this->scope === $scope) {
                $this->stop();
            }
        });

        $this->scope = $scope;
        $scope->spawn($this->subscribeForever(...));
    }

    public function stop(): void
    {
        $scope = $this->scope;
        $this->scope = null;
        $this->listening = false;

        $scope?->cancel();
    }

    /**
     * Send a message to the others, or, while a flush is owed to them, that flush in its place.
     */
    private function publish(string $message): bool
    {
        if ($this->owed > 0 && microtime(true) < $this->publishAgainAt) {
            $this->owed++;

            return ($this->canListen)();
        }

        $send = fn () => $this->send(fn () => ($this->redis)()->connection($this->connection), $message);

        // A client that goes away cancels its request, and a message cut short would leave the
        // others with the old value. The cancellation is delivered once the message is out.
        $sent = function_exists('Async\\protect') ? protect($send) : $send();

        return $sent || ($this->canListen)();
    }

    /**
     * @param  Closure(): Connection  $connection
     */
    private function send(Closure $connection, string $message): bool
    {
        $owed = $this->owed;

        try {
            $taken = $connection()->publish($this->channel, $this->id.($owed > 0 ? self::FLUSH : $message));

            if ($taken === false) {
                throw new \RuntimeException('Redis refused PUBLISH');
            }

            // A publish that failed while this one was on its way may have failed after it.
            if ($this->owed === $owed) {
                $this->owed = 0;
            }

            return true;
        } catch (Throwable $e) {
            $this->owed++;
            $this->publishAgainAt = microtime(true) + self::PUBLISH_PAUSE_SECONDS;

            if (self::isCancellation($e)) {
                throw $e;
            }

            $this->reportOutage($e->getMessage());

            return false;
        }
    }

    /**
     * Hold a subscription until the channel is stopped.
     */
    private function subscribeForever(): void
    {
        $pause = self::RECONNECT_MIN_MS;

        while ($this->scope !== null) {
            try {
                if (! $this->subscribe()) {
                    return;
                }

                $this->reportOutage('the subscription ended');
            } catch (Throwable $e) {
                if (self::isCancellation($e)) {
                    return;
                }

                $this->reportOutage($e->getMessage());
            }

            $pause = $this->listening ? self::RECONNECT_MIN_MS : min($pause * 2, self::RECONNECT_MAX_MS);
            $this->listening = false;

            try {
                delay($pause);
            } catch (\Cancellation) {
                return;
            }
        }
    }

    /**
     * Receive until the link is lost, which phpredis tells by an exception or by returning.
     *
     * @return bool  false when this connection can never subscribe
     */
    private function subscribe(): bool
    {
        // Its own connection: a subscribed one takes no other command, and the application's pool
        // would be short of it.
        $connection = $this->dedicatedConnection();
        $client = $connection->client();

        if (! $client instanceof Redis) {
            error_log("[async] cache invalidation on '{$this->channel}' cannot be received: '{$this->connection}' is a "
                .'cluster or not a phpredis connection. This worker sends its own and hears nobody');

            return false;
        }

        $client->setOption(Redis::OPT_READ_TIMEOUT, self::READ_TIMEOUT);

        $pings = $this->scope?->spawn($this->pingForever(...));

        try {
            $client->subscribe(
                [$this->channel, $this->ownChannel()],
                fn (Redis $redis, string $channel, string $message) => $this->receive($message),
            );
        } finally {
            $pings?->cancel();
            self::close($connection);
        }

        return true;
    }

    /**
     * Send this subscriber pings on a channel nobody else reads. phpredis does not say when Redis
     * has taken a subscription, and the first ping to come back does; the later ones keep a link
     * that died without a word from passing for a quiet one.
     */
    private function pingForever(): void
    {
        $connection = null;
        $silentUntil = microtime(true) + self::SILENCE_REPORTED_AFTER;

        while (true) {
            if (! $this->listening && microtime(true) > $silentUntil) {
                $this->reportOutage("this worker does not receive its own messages, as when an ACL does not grant it both "
                    ."'{$this->channel}' and '{$this->channel}:*'");
            }

            try {
                $connection ??= $this->dedicatedConnection();
                $connection->publish($this->ownChannel(), $this->id.self::PING);

                if ($this->owed > 0) {
                    $this->send(fn () => $connection, self::FLUSH);
                }
            } catch (Throwable $e) {
                if (self::isCancellation($e)) {
                    self::close($connection);

                    return;
                }

                self::close($connection);
                $connection = null;
            }

            try {
                delay($this->listening ? self::PING_LISTENING_MS : self::PING_STARTING_MS);
            } catch (\Cancellation) {
                self::close($connection);

                return;
            }
        }
    }

    private function receive(string $message): void
    {
        $origin = substr($message, 0, self::ID_LENGTH);
        $kind = $message[self::ID_LENGTH] ?? '';

        if ($kind === self::PING) {
            $this->startedToReceive();

            return;
        }

        // Redis delivers a message to its sender too, which has already acted on it.
        if ($origin === $this->id || $this->invalidate === null) {
            return;
        }

        match ($kind) {
            self::FORGET => ($this->invalidate)(substr($message, self::ID_LENGTH + 1)),
            self::FLUSH => ($this->invalidate)(null),
            default => null,
        };
    }

    private function startedToReceive(): void
    {
        if ($this->listening || $this->scope === null) {
            return;
        }

        $this->listening = true;

        // Whatever was sent before this moment did not reach this worker.
        if ($this->invalidate !== null) {
            ($this->invalidate)(null);
        }

        if ($this->outageReported) {
            $this->outageReported = false;
            error_log("[async] cache invalidation on '{$this->channel}' is received again; the store was emptied");
        }
    }

    private function ownChannel(): string
    {
        return $this->channel.':'.$this->id;
    }

    /** A connection nobody else holds, with every setting `database.redis` gives it. */
    private function dedicatedConnection(): Connection
    {
        return ($this->redis)()->resolve($this->connection);
    }

    private static function close(?Connection $connection): void
    {
        try {
            $connection?->disconnect();
        } catch (Throwable) {
            // The pool of a server that is down fails here too.
        }
    }

    /** Once per outage: the subscriber tries again for as long as it lasts. */
    private function reportOutage(string $reason): void
    {
        if ($this->outageReported) {
            return;
        }

        $this->outageReported = true;
        error_log("[async] cache invalidation on '{$this->channel}' is interrupted, the cache works on without it: {$reason}");
    }

    /**
     * phpredis reports a cancelled wait as its own read error, with the cancellation as the
     * previous exception.
     */
    private static function isCancellation(Throwable $e): bool
    {
        do {
            if ($e instanceof \Cancellation) {
                return true;
            }
        } while ($e = $e->getPrevious());

        return false;
    }
}
