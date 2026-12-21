<?php

namespace Spawn\Laravel\Tests;

use Illuminate\Database\Eloquent\Collection;
use Illuminate\Database\Eloquent\Model;
use Illuminate\Support\Carbon;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Spawn\Laravel\Cache\LocalStore;
use Spawn\Laravel\Cache\LocalTables;
use Spawn\Laravel\Cache\ObjectTemplate;

enum TemplateStatus: string
{
    case Open = 'open';
}

class TemplateParent
{
    public private(set) mixed $guarded = null;

    private mixed $hidden = null;

    public function fill(mixed $hidden, mixed $guarded): static
    {
        $this->hidden = $hidden;
        $this->guarded = $guarded;

        return $this;
    }

    public function hidden(): mixed
    {
        return $this->hidden;
    }
}

class TemplateChild extends TemplateParent
{
    /** The parent's property of this name is another one. */
    private mixed $hidden = 'child';

    protected array $list = [];

    public mixed $next = null;

    public function push(mixed ...$items): static
    {
        array_push($this->list, ...$items);

        return $this;
    }

    public function list(): array
    {
        return $this->list;
    }

    public function own(): mixed
    {
        return $this->hidden;
    }
}

final readonly class TemplateMoney
{
    public function __construct(public int $amount, public TemplateStatus $status = TemplateStatus::Open, public array $tags = [])
    {
    }
}

final readonly class TemplateLazyText
{
    public string $text;

    public function text(string $made): string
    {
        return $this->text ??= $made;
    }
}

/** What an event with SerializesModels does: the model is read again for each reader. */
class TemplateWoken
{
    public static int $times = 0;

    public int $woken = 0;

    public function __wakeup(): void
    {
        $this->woken = ++self::$times;
    }
}

/** The same through the method SerializesModels has. */
class TemplateUnserialized extends TemplateParent
{
    public static int $times = 0;

    public int $woken = 0;

    public function __unserialize(array $data): void
    {
        $this->woken = ++self::$times;
    }
}

final readonly class TemplateBox
{
    public function __construct(public \stdClass $content)
    {
    }
}

class TemplateHooked
{
    public ?\stdClass $content = null {
        set => $value;
    }
}

class TemplateOwnClone
{
    public ?string $id = 'original';

    public function __clone()
    {
        $this->id = null;
    }
}

class TemplateModel extends Model
{
    protected $guarded = [];

    protected $casts = ['at' => 'datetime'];

    /** Named here, so that no database is asked for it. */
    protected $dateFormat = 'Y-m-d H:i:s';
}

class ObjectTemplateTest extends TestCase
{
    private function store(): LocalStore
    {
        if (! class_exists(\Async\SharedTable::class)) {
            $this->markTestSkipped('This build of TrueAsync has no Async\\SharedTable.');
        }

        return new LocalStore(LocalTables::make(10));
    }

    /** The template of the value as the store makes it. */
    private function template(mixed $value): ?ObjectTemplate
    {
        return ObjectTemplate::ofSerialized(serialize($value));
    }

    private function copy(mixed $value): mixed
    {
        $template = $this->template($value);
        $this->assertNotNull($template, 'the value was not taken');

        return $template->copy();
    }

    /**
     * Random graphs, with objects met twice and cycles: a copy is what unserialize() gives, and
     * serialize() writes identity down, so equal strings mean equal graphs.
     */
    public function test_a_copy_is_what_unserialize_would_give(): void
    {
        mt_srand(55);

        for ($round = 0; $round < 300; $round++) {
            $made = [];
            $build = function (int $depth) use (&$build, &$made): mixed {
                $kind = mt_rand(0, $depth > 4 ? 3 : 9);

                return match (true) {
                    $kind === 0 => mt_rand(),
                    $kind === 1 => 'text '.mt_rand(),
                    $kind === 2 => TemplateStatus::Open,
                    $kind === 3 => $made === [] ? null : $made[array_rand($made)],
                    $kind === 4 => new TemplateMoney(mt_rand()),
                    $kind === 5 => Carbon::createFromTimestamp(mt_rand()),
                    $kind === 6 => ['a' => $build($depth + 1), 7 => [$build($depth + 1), $build($depth + 1)]],
                    $kind === 7 => (function () use (&$made, $build, $depth) {
                        $made[] = $object = new \stdClass();
                        $object->{'1'} = $build($depth + 1);
                        $object->name = [$build($depth + 1)];

                        return $object;
                    })(),
                    default => (function () use (&$made, $build, $depth) {
                        $made[] = $object = new TemplateChild();
                        $object->fill($build($depth + 1), $build($depth + 1));
                        $object->push($build($depth + 1), [$build($depth + 1)]);
                        $object->next = $build($depth + 1);

                        return $object;
                    })(),
                };
            };
            $value = [$build(0), $build(0)];
            $stored = serialize($value);
            $template = $this->template($value);

            $this->assertNotNull($template);
            $this->assertSame($stored, serialize($template->copy()), "round {$round}");
            [$one, $two] = [$template->copy(), $template->copy()];
            $this->assertSame([], array_intersect_key(self::objects($one), self::objects($two)), "round {$round}: two copies share an object");
            $this->assertSame($stored, serialize($two), "round {$round}, a later copy");
        }
    }

    /**
     * Every object in a value that can change, by id.
     *
     * @return array<int, class-string>
     */
    private static function objects(mixed $value, array &$found = []): array
    {
        if (is_object($value)) {
            if ($value instanceof \UnitEnum || isset($found[spl_object_id($value)])) {
                return $found;
            }

            $found[spl_object_id($value)] = $value::class;
            $value = get_mangled_object_vars($value);
        }

        foreach (is_array($value) ? $value : [] as $element) {
            self::objects($element, $found);
        }

        return $found;
    }

    public function test_a_change_to_a_copy_stays_in_it(): void
    {
        $shared = (object) ['name' => 'stored'];
        $value = [
            'child' => (new TemplateChild())->fill($shared, $shared)->push($shared, ['deep' => $shared]),
            'date' => Carbon::parse('2026-01-01'),
        ];
        $template = $this->template($value);

        $copy = $template->copy();
        $this->assertSame($copy['child']->hidden(), $copy['child']->guarded, 'one object became two');
        $this->assertSame($copy['child']->hidden(), $copy['child']->list()[1]['deep']);
        $copy['child']->hidden()->name = 'changed';
        $copy['child']->push('more');
        $copy['date']->addYear();

        $this->assertSame(serialize($value), serialize($template->copy()));
        $this->assertSame('child', $template->copy()['child']->own());
    }

    public function test_a_cycle_leads_back_to_the_copy(): void
    {
        $parent = new TemplateChild();
        $parent->next = (new TemplateChild())->fill($parent, null);

        $copy = $this->copy($parent);

        $this->assertSame($copy, $copy->next->hidden());
    }

    /** A property without a value can be set once even in a readonly object. */
    public function test_a_readonly_object_is_copied_too(): void
    {
        $empty = (new \ReflectionClass(TemplateLazyText::class))->newInstanceWithoutConstructor();
        $template = $this->template([$empty]);

        $this->assertSame('first', $template->copy()[0]->text('first'));
        $this->assertSame('second', $template->copy()[0]->text('second'));
    }

    public function test_eloquent_models_come_back_whole(): void
    {
        $model = static function (int $id): TemplateModel {
            $model = (new TemplateModel())->setRawAttributes(['id' => $id, 'at' => '2026-01-01 00:00:00'], true);
            $model->exists = true;

            return $model;
        };
        $models = new Collection([$model(1)->setRelation('team', $model(2)), $model(3)]);
        $template = $this->template($models);

        $changed = $template->copy();
        $changed[0]->id = 100;
        $changed[0]->team->id = 200;
        $changed->push($model(4));

        $copy = $template->copy();
        $this->assertSame($models->toArray(), $copy->toArray());
        $this->assertTrue($copy[0]->exists);
        $this->assertFalse($copy[0]->isDirty());
        $this->assertSame('2026-01-01', $copy[0]->at->toDateString());
    }

    /** @return array<string, array{\Closure(): object}> */
    public static function refused(): array
    {
        return [
            'a __clone() of its own' => [static fn () => new TemplateOwnClone()],
            'a readonly property to be pointed elsewhere' => [static fn () => new TemplateBox((object) ['a' => 1])],
            'a hooked property' => [static function () {
                $object = new TemplateHooked();
                $object->content = (object) ['a' => 1];

                return $object;
            }],
            'an object that hides others' => [static fn () => new \ArrayObject([(object) ['a' => 1]])],
            'a property that is a reference' => [static function () {
                $object = (object) ['active' => 'a'];
                $object->query = &$object->active;

                return $object;
            }],
            'names of properties it does not have' => [static fn () => (object) (array) (new TemplateChild())->fill((object) ['a' => 1], null)],
            'a list with references to a scalar' => [static function () {
                $scalar = 1;

                return (object) ['list' => [&$scalar, &$scalar]];
            }],
            'a list with references to an object' => [static function () {
                $inner = (object) ['a' => 1];

                return (object) ['list' => [&$inner, &$inner]];
            }],
        ];
    }

    /** What clone would not copy faithfully is kept serialized, and reads the same. */
    #[DataProvider('refused')]
    public function test_the_store_falls_back_to_serialization(\Closure $make): void
    {
        $value = $make();
        $this->assertNull($this->template([$value]));

        $store = $this->store();
        $store->put('k', [$value], 60);

        $this->assertSame(serialize([$value]), serialize($store->get('k')));
        $this->assertNotSame($store->get('k')[0], $store->get('k')[0]);
    }

    public function test_an_object_that_does_something_on_waking_does_it_for_each_reader(): void
    {
        $store = $this->store();
        TemplateWoken::$times = 0;
        $store->put('k', new TemplateWoken(), 60);

        $this->assertSame(0, TemplateWoken::$times, 'it was woken by the write');
        $this->assertSame([1, 2], [$store->get('k')->woken, $store->get('k')->woken]);

        TemplateUnserialized::$times = 0;
        $store->put('k', new TemplateUnserialized(), 60);

        $this->assertSame(0, TemplateUnserialized::$times, 'it was woken by the write');
        $this->assertSame([1, 2], [$store->get('k')->woken, $store->get('k')->woken]);
    }

    public function test_immutable_dates_are_copied_too(): void
    {
        $template = $this->template([new \DateTimeImmutable('2026-01-01'), new \DateTimeZone('UTC')]);

        $this->assertNotSame($template->copy()[0], $template->copy()[0]);
        $this->assertNotSame($template->copy()[1], $template->copy()[1]);
    }

    /** The store must hold templates for what they are made for, or all of this is for nothing. */
    public function test_the_store_keeps_templates(): void
    {
        $store = $this->store();
        $store->put('k', new Collection([(new TemplateModel())->setRawAttributes(['id' => 1])]), 60);

        $store->get('k');
        $store->get('k');

        $kept = (fn () => $this->read->peek('=k'))->call($store);
        $this->assertInstanceOf(ObjectTemplate::class, $kept['value']);
    }
}
