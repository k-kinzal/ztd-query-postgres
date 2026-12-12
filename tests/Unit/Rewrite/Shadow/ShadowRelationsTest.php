<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Shadow;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;

#[CoversClass(ShadowRelations::class)]
final class ShadowRelationsTest extends TestCase
{
    public function testHasMatchesTheExactName(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []]]);

        self::assertTrue($relations->has('users'));
        self::assertFalse($relations->has('Users'));
    }

    public function testGetReturnsWhatTheShadowHolds(): void
    {
        $relations = new ShadowRelations(['v' => ['viewSql' => 'SELECT 1']]);

        self::assertSame(['viewSql' => 'SELECT 1'], $relations->get('v'));
        self::assertNull($relations->get('w'));
    }

    public function testColumnsReturnsTheColumnsOfATableOnly(): void
    {
        $relations = new ShadowRelations([
            'users' => ['rows' => [], 'columns' => [2 => 'id', 5 => 'name'], 'columnTypes' => []],
            'v' => ['viewSql' => 'SELECT 1'],
        ]);

        self::assertSame(['id', 'name'], $relations->columns('users'));
        self::assertNull($relations->columns('v'));
        self::assertNull($relations->columns('missing'));
    }

    public function testStorageReturnsTheTableHoldingThePartitionRows(): void
    {
        $relations = new ShadowRelations([
            'logs_2024' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => [], 'storageTable' => 'logs'],
            'users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []],
        ]);

        self::assertSame('logs', $relations->storage('logs_2024'));
        self::assertSame('users', $relations->storage('users'));
        self::assertSame('missing', $relations->storage('missing'));
    }

    public function testRowColumnsListsColumnsInTheOrderTheyFirstAppear(): void
    {
        self::assertSame(['id', 'name', 'age'], ShadowRelations::rowColumns([['id' => 1, 'name' => 'a'], ['age' => 3, 'id' => 2]]));
    }
}
