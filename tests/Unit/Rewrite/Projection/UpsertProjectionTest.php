<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\InsertClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\ColumnAssignment;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\UpsertProjection;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\WriteSelect;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

#[CoversClass(UpsertProjection::class)]
#[UsesClass(ColumnAssignment::class)]
final class UpsertProjectionTest extends TestCase
{
    public function testOfAddsTheUpsertValuesToTheIncomingRows(): void
    {
        $statement = AnalyzedSql::onUsers("INSERT INTO users AS t VALUES (7, 'b') ON CONFLICT (id) DO UPDATE SET name = t.name || EXCLUDED.name WHERE t.id > 0");
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        self::assertNotNull($insert->upsert);

        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => ['name' => new ColumnDeclaration(ColumnTypeFamily::STRING, 'VARCHAR(5)')]]]);

        $select = (new UpsertProjection($statement, SourceText::of($statement), new ColumnAssignment($relations, new StatementTokens($statement)), ''))->of(new WriteSelect('SELECT 7 AS "id", \'b\' AS "name"'), $insert->upsert, 'users', 't', ['id', 'name'], [['id']], [], null, $insert->scopeId());

        self::assertSame(
            'SELECT "__ztd_incoming"."id" AS "id", "__ztd_incoming"."name" AS "name",'
            . ' (SELECT pg_catalog."varchar"(CAST(("__ztd_existing"."name" || "__ztd_incoming"."name") AS VARCHAR), 9, false) FROM "users" AS "__ztd_existing" WHERE (("__ztd_existing"."id" = "__ztd_incoming"."id")) LIMIT 1) AS "__ztd_upsert_value_0",'
            . ' (SELECT ("__ztd_existing"."id" > 0) FROM "users" AS "__ztd_existing" WHERE (("__ztd_existing"."id" = "__ztd_incoming"."id")) LIMIT 1) AS "__ztd_upsert_predicate"'
            . ' FROM (SELECT 7 AS "id", \'b\' AS "name") AS "__ztd_incoming"',
            $select->select,
        );
    }

    public function testOfReturnsTheIncomingRowsOfDoNothing(): void
    {
        $statement = AnalyzedSql::onUsers("INSERT INTO users VALUES (7, 'b') ON CONFLICT DO NOTHING");
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        self::assertNotNull($insert->upsert);
        $incoming = new WriteSelect('SELECT 1');

        self::assertSame($incoming, (new UpsertProjection($statement, SourceText::of($statement), new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)), ''))->of($incoming, $insert->upsert, 'users', null, ['id', 'name'], [['id']], [], null, $insert->scopeId()));
    }

    public function testBoundReadsColumnsFromTheExistingOrIncomingRow(): void
    {
        $statement = AnalyzedSql::onUsers("INSERT INTO users VALUES (7, 'b') ON CONFLICT (id) DO UPDATE SET name = name || excluded.name || users.name");
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        self::assertNotNull($insert->upsert);

        self::assertSame(
            '("__ztd_existing"."name" || "__ztd_incoming"."name" || "__ztd_existing"."name")',
            (new UpsertProjection($statement, SourceText::of($statement), new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)), ''))->bound($insert->upsert->assignments[0]->valueSpan, ['users', 'users'], $insert->scopeId(), '__ztd_existing'),
        );
    }

    public function testConflictMatchesAnyCandidateKey(): void
    {
        $statement = AnalyzedSql::statement('SELECT 1');

        self::assertSame('(("e"."id" = "i"."id") OR ("e"."a" = "i"."a" AND "e"."b" = "i"."b"))', (new UpsertProjection($statement, SourceText::of($statement), new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)), ''))->conflict([['id'], [], ['a', 'b']], '"e"', '"i"'));
        self::assertSame('FALSE', (new UpsertProjection($statement, SourceText::of($statement), new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)), ''))->conflict([], '"e"', '"i"'));
    }
}
