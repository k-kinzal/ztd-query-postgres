<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\DeleteClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\ReturningItems;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(ReturningItems::class)]
final class ReturningItemsTest extends TestCase
{
    public function testOfProjectsColumnsAliasesAndStars(): void
    {
        $sql = 'DELETE FROM users RETURNING *, id AS key, users.name';
        $statement = AnalyzedSql::onUsers($sql);
        $delete = $statement->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);

        $projection = (new ReturningItems($statement))->of($delete->returningShape, $sql);

        self::assertSame([
            ['source' => null, 'output' => null],
            ['source' => 'id', 'output' => 'key'],
            ['source' => 'name', 'output' => 'name'],
        ], $projection?->items());
        self::assertNull((new ReturningItems($statement))->of(null, $sql));
    }

    public function testOfRefusesAnExpression(): void
    {
        $sql = 'DELETE FROM users RETURNING id + 1';
        $statement = AnalyzedSql::onUsers($sql);
        $delete = $statement->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);

        $this->expectException(UnsupportedSqlException::class);

        (new ReturningItems($statement))->of($delete->returningShape, $sql);
    }

    public function testSourceColumnReadsAColumnOptionallyAliased(): void
    {
        $statement = AnalyzedSql::onUsers('DELETE FROM users RETURNING id AS key, name n, id + 1 AS next');
        $delete = $statement->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);
        $shape = $delete->returningShape;
        self::assertNotNull($shape);
        $items = new ReturningItems($statement);
        $tokens = new StatementTokens($statement);

        self::assertSame(['id', 'name', null], array_map(static fn ($field): ?string => $items->sourceColumn($field, $tokens), $shape->fields));
    }
}
