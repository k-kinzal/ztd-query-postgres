<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\RemovedTableException;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\RemovedTables;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(RemovedTables::class)]
final class RemovedTablesTest extends TestCase
{
    #[TestWith(['SELECT * FROM users', 'users'])]
    #[TestWith(['SELECT * FROM public.users', 'public.users'])]
    #[TestWith(['SELECT * FROM orders WHERE id IN (SELECT id FROM users)', 'users'])]
    #[TestWith(['INSERT INTO users (id) VALUES (1)', 'users'])]
    #[TestWith(['INSERT INTO orders SELECT id FROM users', 'users'])]
    #[TestWith(['UPDATE users SET id = 2', 'users'])]
    #[TestWith(['DELETE FROM users', 'users'])]
    public function testAssertNoneNamedRefusesADroppedTable(string $sql, string $relation): void
    {
        $registry = AnalyzedSql::users();
        $registry->register('orders', new TableDefinition(['id'], ['id' => 'INTEGER'], ['id'], ['id'], []));
        $registry->markRemoved('users');
        $statement = AnalyzedSql::against($sql, $registry);

        $this->expectExceptionObject(new RemovedTableException($sql, 'users', sprintf('relation "%s" does not exist', $relation), '42P01'));

        (new RemovedTables($registry, new ShadowStore(), new ViewDefinitionSet()))->assertNoneNamed($statement, $sql);
    }

    #[TestWith(['SELECT * FROM orders'])]
    #[TestWith(['WITH users AS (SELECT 1 AS id) SELECT * FROM users'])]
    #[TestWith(['SELECT * FROM (SELECT 1 AS id) AS users'])]
    public function testAssertNoneNamedAcceptsWhatIsNotTheDroppedTable(string $sql): void
    {
        $registry = AnalyzedSql::users();
        $registry->register('orders', new TableDefinition(['id'], ['id' => 'INTEGER'], ['id'], ['id'], []));
        $registry->markRemoved('users');
        $statement = AnalyzedSql::against($sql, $registry);

        (new RemovedTables($registry, new ShadowStore(), new ViewDefinitionSet()))->assertNoneNamed($statement, $sql);

        self::assertTrue($registry->isRemoved('users'));
    }

    public function testNamesIsTrueInASessionThatKnowsNothingElse(): void
    {
        $registry = AnalyzedSql::users();
        $registry->markRemoved('users');
        $statement = AnalyzedSql::against('SELECT * FROM users', $registry);

        self::assertTrue((new RemovedTables($registry, new ShadowStore(), new ViewDefinitionSet()))->names($statement->tableReferences()[0]));
    }

    public function testNamesIsFalseForATableCreatedAgain(): void
    {
        $registry = new TableDefinitionRegistry();
        $definition = new TableDefinition(['id'], ['id' => 'INTEGER'], ['id'], ['id'], []);
        $registry->register('users', $definition);
        $registry->markRemoved('users');
        $registry->register('users', $definition);
        $statement = AnalyzedSql::against('SELECT * FROM users', $registry);

        self::assertFalse((new RemovedTables($registry, new ShadowStore(), new ViewDefinitionSet()))->names($statement->tableReferences()[0]));
    }

    public function testRefusalIsPostgreSqlsUndefinedTable(): void
    {
        $refusal = (new RemovedTables(AnalyzedSql::users(), new ShadowStore(), new ViewDefinitionSet()))->refusal('SELECT * FROM users', 'users');

        self::assertSame('relation "users" does not exist', $refusal->getMessage());
        self::assertSame('42P01', $refusal->getSqlState());
        self::assertNull($refusal->getDriverErrorCode());
    }
}
