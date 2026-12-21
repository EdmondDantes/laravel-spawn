<?php

namespace Spawn\Laravel\Cache;

use Carbon\Carbon;
use Carbon\CarbonImmutable;
use Closure;
use Illuminate\Database\Eloquent\Collection;
use Illuminate\Database\Eloquent\Model;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;
use ReflectionReference;

/**
 * A value with objects in it, kept so that each reader gets a copy of its own for the price of
 * `clone`.
 *
 * The value is walked once, when it is stored: which objects it holds, and where each is
 * referred to. A copy then clones every object and points the clones at each other. Strings and
 * arrays inside stay shared until somebody writes to them, where unserialize() would build all of
 * them anew.
 *
 * Only for what `clone` copies as unserialize() would; {@see ofSerialized()} answers null for the
 * rest. A `readonly` object is no exception and is copied: a property not set yet can still be, and
 * a WeakMap may tell objects apart.
 *
 * @internal
 */
final class ObjectTemplate
{
    /** Classes of PHP itself whose clone is a full copy. Others may keep objects `clone` shares. */
    private const FAITHFUL = [\stdClass::class, \DateTime::class, \DateTimeImmutable::class, \DateTimeZone::class, \DateInterval::class];

    /** @var list<object> */
    private array $objects = [];

    /** @var array<int, int>  position in `$objects` by object id */
    private array $positions = [];

    /** @var array<string, list<array{int, string, list<array-key>, int}>>  by the class allowed to write the property */
    private array $links = [];

    /** @var list<array{list<array-key>, int}>  the same for the value itself, when it is an array */
    private array $rootLinks = [];

    /** @var list<array{Closure, list<array{int, string, list<array-key>, int}>}> */
    private array $writers = [];

    /** @var array<class-string, bool> */
    private array $faithful = [];

    private function __construct(private readonly mixed $value)
    {
    }

    /**
     * Classes whose own methods for copying do nothing that has to be done for each copy. Eloquent
     * makes a woken model as a new one, and Carbon tells a clone its id.
     */
    private const HARMLESS = [Model::class, Collection::class, Carbon::class, CarbonImmutable::class];

    /**
     * @param  string  $serialized  an object, or an array
     * @return self|null  null when `clone` would not give what unserialize() does
     */
    public static function ofSerialized(string $serialized): ?self
    {
        /* Asked of the classes by name, before any is built: to wake an object may be to query a
         * database. A string inside that only looks like a class costs the template, no more. */
        if (preg_match_all('/([OC]):\d+:"([^"]+)"/', $serialized, $found) === false || in_array('C', $found[1], true)) {
            return null;
        }

        foreach (array_unique($found[2]) as $class) {
            if (class_exists($class, false) && ! self::isFaithful($class)) {
                return null;
            }
        }

        try {
            $value = @unserialize($serialized);
        } catch (\Cancellation $e) {
            throw $e;
        } catch (\Throwable) {
            return null;
        }

        return $value === false ? null : self::of($value);
    }

    /**
     * @param  mixed  $value  an object or an array that nobody else holds
     */
    private static function of(mixed $value): ?self
    {
        $template = new self($value);

        if (! $template->walk($value, [], function (array $path, int $position) use ($template): void {
            $template->rootLinks[] = [$path, $position];
        })) {
            return null;
        }

        foreach ($template->links as $class => $links) {
            // PHP does not let a closure into a class of its own, and those have public properties only.
            $scope = $class === '' || (new ReflectionClass($class))->isInternal() ? self::class : $class;
            $template->writers[] = [Closure::bind(self::writer(), null, $scope), $links];
        }

        $template->links = $template->positions = $template->faithful = [];

        return $template;
    }

    public function copy(): mixed
    {
        $copies = [];

        foreach ($this->objects as $object) {
            $copies[] = clone $object;
        }

        foreach ($this->writers as [$write, $links]) {
            $write($copies, $links);
        }

        $value = $this->value;

        foreach ($this->rootLinks as [$path, $position]) {
            if ($path === []) {
                return $copies[$position];
            }

            $target = &$value;
            foreach ($path as $key) {
                $target = &$target[$key];
            }
            $target = $copies[$position];
            unset($target);
        }

        return $value;
    }

    private static function writer(): Closure
    {
        return static function (array $copies, array $links): void {
            foreach ($links as [$owner, $property, $path, $position]) {
                if ($path === []) {
                    $copies[$owner]->$property = $copies[$position];
                } elseif (! isset($path[1])) {
                    $copies[$owner]->$property[$path[0]] = $copies[$position];
                } else {
                    $target = &$copies[$owner]->$property;
                    foreach ($path as $key) {
                        $target = &$target[$key];
                    }
                    $target = $copies[$position];
                    unset($target);
                }
            }
        };
    }

    /**
     * @param  list<array-key>  $path
     * @param  Closure(list<array-key>, int): void  $link  told where an object that has to be copied is
     */
    private function walk(mixed $value, array $path, Closure $link): bool
    {
        if (is_object($value)) {
            $position = $this->add($value);

            if ($position === null) {
                return false;
            }

            if ($position >= 0) {
                $link($path, $position);
            }

            return true;
        }

        if (is_array($value)) {
            foreach ($value as $key => $element) {
                if (! is_object($element) && ! is_array($element)) {
                    if (ReflectionReference::fromArrayElement($value, $key) !== null) {
                        return false;
                    }

                    continue;
                }

                if (ReflectionReference::fromArrayElement($value, $key) !== null
                    || ! $this->walk($element, [...$path, $key], $link)) {
                    return false;
                }
            }
        }

        return true;
    }

    /**
     * @return int|null  its position, -1 for an enum case, null for one that cannot be cloned
     */
    private function add(object $object): ?int
    {
        if (isset($this->positions[spl_object_id($object)])) {
            return $this->positions[spl_object_id($object)];
        }

        if ($object instanceof \UnitEnum) {
            return -1;
        }

        if (! ($this->faithful[$object::class] ??= self::isFaithful($object::class))) {
            return null;
        }

        $position = count($this->objects);
        $this->objects[] = $object;
        $this->positions[spl_object_id($object)] = $position;
        $properties = get_mangled_object_vars($object);

        foreach ($properties as $name => $value) {
            // clone keeps a reference, so every copy would write to the same variable.
            if (ReflectionReference::fromArrayElement($properties, $name) !== null) {
                return null;
            }

            if (! is_object($value) && ! is_array($value)) {
                continue;
            }

            $name = (string) $name;
            [$class, $property] = [$object::class, $name];

            if (($name[0] ?? '') === "\0") {
                [, $class, $property] = explode("\0", $name, 3);
                $class = $class === '*' ? $object::class : $class;
            }

            $found = [];

            if (! $this->walk($value, [], static function (array $path, int $position) use (&$found): void {
                $found[] = [$path, $position];
            })) {
                return null;
            }

            if ($found === []) {
                continue;
            }

            // An array cast to an object may have names that belong to no property of it.
            if (($name[0] ?? '') === "\0" && ! ($object instanceof $class && property_exists($class, $property))) {
                return null;
            }

            if (property_exists($class, $property)) {
                $declared = new ReflectionProperty($class, $property);

                // Neither lets a clone's property be pointed at another object.
                if ($declared->isReadOnly() || $declared->hasHooks()) {
                    return null;
                }

                // Where a property with private(set) may be written from.
                $class = $declared->getDeclaringClass()->getName();
            }

            foreach ($found as [$path, $target]) {
                $this->links[$class][] = [$position, $property, $path, $target];
            }
        }

        return $position;
    }

    /**
     * @param  class-string  $name
     */
    private static function isFaithful(string $name): bool
    {
        // What a class does when it is cloned or woken is done once for all copies here, or not at all.
        foreach (['__clone', '__wakeup', '__unserialize'] as $method) {
            if (method_exists($name, $method)) {
                $declares = (new ReflectionMethod($name, $method))->getDeclaringClass();

                if (! $declares->isInternal() && ! in_array($declares->getName(), self::HARMLESS, true)) {
                    return false;
                }
            }
        }

        $class = new ReflectionClass($name);

        while (! $class->isInternal()) {
            $class = $class->getParentClass();

            if ($class === false) {
                return true;
            }
        }

        return in_array($class->getName(), self::FAITHFUL, true);
    }
}
