<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Mutation\Table;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Table\MultiDropTableMutation;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\Mutation\Table\DropTableMutation;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(MultiDropTableMutation::class)]
final class MultiDropTableMutationTest extends TestCase
{
    public function testApplyDropsEveryTable(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('a', new TableDefinition(['id'], [], [], [], []));
        $registry->register('b', new TableDefinition(['id'], [], [], [], []));
        $store = new ShadowStore();
        $store->set('a', [['id' => 1]]);

        (new MultiDropTableMutation([new DropTableMutation('a', $registry, 'DROP TABLE a, b'), new DropTableMutation('b', $registry, 'DROP TABLE a, b')]))->apply($store, []);

        self::assertFalse($registry->has('a'));
        self::assertFalse($registry->has('b'));
    }

    public function testTableNameIsTheFirstTableDropped(): void
    {
        $registry = new TableDefinitionRegistry();

        self::assertSame('a', (new MultiDropTableMutation([new DropTableMutation('a', $registry, ''), new DropTableMutation('b', $registry, '')]))->tableName());
    }
}
