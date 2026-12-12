<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\UpdateClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\UpdateProjection;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(UpdateProjection::class)]
final class UpdateProjectionTest extends TestCase
{
    public function testOfSelectsTheUpdatedRowsWithTheirIdentity(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => [], 'primaryKeys' => ['id']]]);
        $statement = AnalyzedSql::onUsers("UPDATE users u SET name = 'x' || s.n FROM (SELECT 'y' AS n) s WHERE u.id = 7");
        $update = $statement->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        $select = (new UpdateProjection($relations, new StatementTokens($statement)))->of($update, SourceText::of($statement), $statement->toString());

        self::assertSame('SELECT \'x\' || s.n AS "name", "u"."id", "u"."id" AS "__ztd_original_id" FROM "users" AS "u", (SELECT \'y\' AS n) s WHERE u.id = 7', $select->select);
    }

    public function testPrimaryKeysReturnsTheKeysOfATable(): void
    {
        $relations = new ShadowRelations([
            'users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => [], 'primaryKeys' => ['id']],
            'v' => ['viewSql' => 'SELECT 1'],
        ]);
        $statement = AnalyzedSql::statement('SELECT 1');
        $projection = new UpdateProjection($relations, new StatementTokens($statement));

        self::assertSame(['id'], $projection->primaryKeys('users'));
        self::assertSame([], $projection->primaryKeys('v'));
        self::assertSame([], $projection->primaryKeys('missing'));
    }
}
