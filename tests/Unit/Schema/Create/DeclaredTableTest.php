<?php

declare(strict_types=1);

namespace Tests\Unit\Schema\Create;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Schema\ReferentialAction as DeclaredAction;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Schema\Create\DeclaredTable;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\Key\ReferentialAction;

#[CoversClass(DeclaredTable::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Create\CheckConstraints::class)]
#[UsesClass(\ZtdQuery\Schema\CheckConstraint::class)]
final class DeclaredTableTest extends TestCase
{
    public function testDefinitionBuildsTheTableDefinition(): void
    {
        $sql = "CREATE TABLE t (id SERIAL PRIMARY KEY, seq INT DEFAULT nextval('s'), at timestamp(3) with time zone NOT NULL, code \"Mixed\" DEFAULT 'x') PARTITION BY LIST (id)";
        $statement = AnalyzedSql::statement($sql);

        $definition = (new DeclaredTable())->definition(AnalyzedSql::declaration($sql), $statement);

        self::assertNotNull($definition);
        self::assertSame(['id', 'seq', 'at', 'code'], $definition->columns);
        self::assertSame(['id', 'seq'], array_keys($definition->identityStrategies));
        self::assertSame(['code' => "'x'"], $definition->columnDefaults);
        self::assertSame('TIMESTAMP(3) WITH TIME ZONE', $definition->columnTypes['at']);
        self::assertSame('"Mixed"', $definition->columnTypes['code']);
        self::assertSame(['id'], $definition->partitionKey?->expressions);
    }

    public function testCallsNextvalRecognizesASequenceDefault(): void
    {
        $sql = "CREATE TABLE t (a INT DEFAULT (nextval('s')), b INT DEFAULT nextval_like(1), c INT)";
        $tokens = new StatementTokens(AnalyzedSql::statement($sql));
        $columns = AnalyzedSql::declaration($sql)->columns;
        $table = new DeclaredTable();

        self::assertTrue($table->callsNextval($columns[0], $tokens));
        self::assertFalse($table->callsNextval($columns[1], $tokens));
        self::assertFalse($table->callsNextval($columns[2], $tokens));
    }

    public function testUniqueConstraintsNamesEachConstraint(): void
    {
        $declaration = AnalyzedSql::declaration('CREATE TABLE t (id INT PRIMARY KEY UNIQUE, a INT UNIQUE, b INT, c INT, CONSTRAINT bc UNIQUE (b, c), UNIQUE (c, a))');

        self::assertSame(['a_UNIQUE' => ['a'], 'bc' => ['b', 'c'], 'unique_0' => ['c', 'a']], (new DeclaredTable())->uniqueConstraints($declaration));
    }

    public function testForeignKeysConvertsDeclaredForeignKeys(): void
    {
        $declaration = AnalyzedSql::declaration('CREATE TABLE t (a INT REFERENCES p (id) ON DELETE CASCADE, b INT, CONSTRAINT fb FOREIGN KEY (b) REFERENCES q (id) ON UPDATE SET NULL)');

        $foreignKeys = (new DeclaredTable())->foreignKeys($declaration->foreignKeys);

        self::assertSame(['foreign_0', 'fb'], array_keys($foreignKeys));
        self::assertSame('p', $foreignKeys['foreign_0']->referencedTable);
        self::assertSame(ReferentialAction::Cascade, $foreignKeys['foreign_0']->onDelete);
        self::assertSame(ReferentialAction::SetNull, $foreignKeys['fb']->onUpdate);
    }

    public function testActionConvertsEveryReferentialAction(): void
    {
        self::assertSame(ReferentialAction::Cascade, DeclaredTable::action(DeclaredAction::Cascade));
        self::assertSame(ReferentialAction::Restrict, DeclaredTable::action(DeclaredAction::Restrict));
        self::assertSame(ReferentialAction::SetNull, DeclaredTable::action(DeclaredAction::SetNull));
        self::assertSame(ReferentialAction::SetDefault, DeclaredTable::action(DeclaredAction::SetDefault));
        self::assertSame(ReferentialAction::NoAction, DeclaredTable::action(DeclaredAction::NoAction));
        self::assertSame(ReferentialAction::NoAction, DeclaredTable::action(null));
    }

    public function testDeclaresUniqueReadsAColumnOwnUniqueKey(): void
    {
        $declaration = AnalyzedSql::declaration('CREATE TABLE t (a INT UNIQUE, b INT, UNIQUE (b))');
        $table = new DeclaredTable();

        self::assertTrue($table->declaresUnique($declaration, 'a'));
        self::assertFalse($table->declaresUnique($declaration, 'b'));
        self::assertFalse($table->declaresUnique($declaration, 'missing'));
    }

    public function testDefinitionReadsTheCheckConstraints(): void
    {
        $sql = 'CREATE TABLE stock (qty INT CHECK (qty >= 0))';

        $definition = (new DeclaredTable())->definition(AnalyzedSql::declaration($sql), AnalyzedSql::statement($sql));

        self::assertNotNull($definition);
        self::assertSame('stock_qty_check', $definition->checkConstraints[0]->name ?? null);
        self::assertSame('qty >= 0', $definition->checkConstraints[0]->expression ?? null);
    }
}
