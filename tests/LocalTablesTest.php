<?php

namespace Spawn\Laravel\Tests;

use Illuminate\Config\Repository;
use PHPUnit\Framework\TestCase;
use Spawn\Laravel\Cache\LocalTables;

/**
 * A build of TrueAsync without Async\SharedTable. With it, LocalStoreTest has the tests.
 */
class LocalTablesTest extends TestCase
{
    protected function setUp(): void
    {
        if (class_exists(\Async\SharedTable::class)) {
            $this->markTestSkipped('This build of TrueAsync has Async\SharedTable.');
        }
    }

    public function test_a_store_says_what_it_needs(): void
    {
        $this->expectExceptionMessage('needs Async\SharedTable');

        (new LocalTables())->of('local', ['driver' => 'local']);
    }

    /** A store nobody uses must not keep the server from starting. */
    public function test_the_server_has_no_tables_to_hand_over(): void
    {
        $config = new Repository(['cache' => ['stores' => ['local' => ['driver' => 'local']]]]);

        $this->assertSame([], (new LocalTables())->all($config));
    }
}
