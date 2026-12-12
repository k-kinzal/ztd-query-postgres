<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Shadow;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowedStatement;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;

#[CoversClass(ShadowedStatement::class)]
final class ShadowedStatementTest extends TestCase
{
    public function testDeclaredNamesListsTheTopLevelCtes(): void
    {
        $statement = AnalyzedSql::statement('WITH a AS (SELECT 1), b AS (SELECT 2) SELECT * FROM a, b WHERE EXISTS (WITH c AS (SELECT 3) SELECT * FROM c)');

        self::assertSame(['a', 'b'], (new ShadowedStatement($statement, SourceText::of($statement)))->declaredNames());
    }

    public function testReadPutsTheShadowCtesFirst(): void
    {
        $plain = AnalyzedSql::statement(' SELECT 1; ');
        $with = AnalyzedSql::statement('WITH a AS (SELECT 1) SELECT * FROM a');

        self::assertSame('SELECT 1', (new ShadowedStatement($plain, SourceText::of($plain)))->read([]));
        self::assertSame("WITH s AS (SELECT 0)\nSELECT 1", (new ShadowedStatement($plain, SourceText::of($plain)))->read(['s AS (SELECT 0)']));
        self::assertSame("WITH s AS (SELECT 0),\na AS (SELECT 1) SELECT * FROM a", (new ShadowedStatement($with, SourceText::of($with)))->read(['s AS (SELECT 0)']));
    }

    public function testSelectCombinesTheShadowOwnAndAddedCtes(): void
    {
        $statement = AnalyzedSql::statement('WITH RECURSIVE a AS (SELECT 1) DELETE FROM users');
        $shadowed = new ShadowedStatement($statement, SourceText::of($statement));

        self::assertSame("WITH RECURSIVE s AS (SELECT 0),\na AS (SELECT 1),\nx AS (SELECT 2)\nSELECT 3", $shadowed->select(['s AS (SELECT 0)'], ['x AS (SELECT 2)'], 'SELECT 3'));
        $plain = AnalyzedSql::statement('DELETE FROM users');
        self::assertSame('SELECT 3', (new ShadowedStatement($plain, SourceText::of($plain)))->select([], [], 'SELECT 3'));
    }

    public function testOwnCtesReturnsTheTextOfTheTopLevelCtes(): void
    {
        $statement = AnalyzedSql::statement('WITH a AS (SELECT 1) SELECT * FROM a');

        self::assertSame(['a AS (SELECT 1)'], (new ShadowedStatement($statement, SourceText::of($statement)))->ownCtes());
    }

    public function testTopLevelWithIgnoresCtesOfSubqueries(): void
    {
        self::assertNull(ShadowedStatement::topLevelWith(AnalyzedSql::statement('SELECT * FROM (WITH c AS (SELECT 1) SELECT * FROM c) t')));
        self::assertNotNull(ShadowedStatement::topLevelWith(AnalyzedSql::statement('WITH c AS (SELECT 1) SELECT * FROM c')));
    }
}
