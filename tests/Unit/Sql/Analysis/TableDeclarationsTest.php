<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Nullability;
use SqlSemantics\RelationKind;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TableDeclarations;

#[CoversClass(TableDeclarations::class)]
final class TableDeclarationsTest extends TestCase
{
    public function testFromDefinitionDeclaresColumnsKeysAndSystemColumns(): void
    {
        $definition = (new PgSqlSchemaParser())->parse('CREATE TABLE t (id SERIAL PRIMARY KEY, code TEXT NOT NULL UNIQUE, note TEXT DEFAULT \'x\', twice INT GENERATED ALWAYS AS (id * 2) STORED)');
        self::assertNotNull($definition);

        $declaration = (new TableDeclarations())->fromDefinition('t', $definition);

        self::assertSame(RelationKind::BaseTable, $declaration->kind);
        self::assertSame(['id', 'code', 'note', 'twice'], array_map(static fn ($column): string => $column->name, $declaration->columns));
        self::assertSame([Nullability::NonNull, Nullability::NonNull, Nullability::Nullable, Nullability::Nullable], array_map(static fn ($column): Nullability => $column->nullability, $declaration->columns));
        self::assertSame([true, false, true, false], array_map(static fn ($column): bool => $column->hasDefault, $declaration->columns));
        self::assertTrue($declaration->columns[3]->generated);
        self::assertSame(['id'], $declaration->primaryKey);
        self::assertCount(1, $declaration->uniqueConstraints);
        self::assertSame(TableDeclarations::SYSTEM_COLUMNS, $declaration->implicitColumns);
    }

    public function testFromColumnsDeclaresAnIncompleteTable(): void
    {
        $declaration = (new TableDeclarations())->fromColumns('logs', ['id']);

        self::assertFalse($declaration->complete);
        self::assertSame(['id'], array_map(static fn ($column): string => $column->name, $declaration->columns));
    }

    public function testFromViewFieldsSkipsUnnamedFields(): void
    {
        $shape = AnalyzedSql::onUsers('SELECT id, name AS label, 1 + 1 FROM users')->shape();
        self::assertNotNull($shape);

        $declaration = (new TableDeclarations())->fromViewFields('v', $shape->fields, true);

        self::assertSame(RelationKind::View, $declaration->kind);
        self::assertSame(['id', 'label', '?column?'], array_map(static fn ($column): string => $column->name, $declaration->columns));
    }
}
