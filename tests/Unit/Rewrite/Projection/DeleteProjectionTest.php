<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\DeleteClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\DeleteProjection;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;

#[CoversClass(DeleteProjection::class)]
final class DeleteProjectionTest extends TestCase
{
    public function testOfSelectsTheRowsADeleteRemoves(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => []]]);
        $statement = AnalyzedSql::onUsers('DELETE FROM users AS u USING (SELECT 7 AS id) s WHERE u.id = s.id');
        $delete = $statement->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);

        $select = (new DeleteProjection($relations))->of($delete, SourceText::of($statement));

        self::assertSame('SELECT "u"."id" AS "id", "u"."name" AS "name" FROM "users" AS "u", (SELECT 7 AS id) s WHERE u.id = s.id', $select->select);
        self::assertSame([], $select->ctes);
    }

    public function testOfSelectsEveryColumnOfATableWithoutKnownColumns(): void
    {
        $statement = AnalyzedSql::statement('DELETE FROM logs');
        $delete = $statement->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);

        self::assertSame('SELECT "logs".* FROM "logs"', (new DeleteProjection(new ShadowRelations([])))->of($delete, SourceText::of($statement))->select);
    }
}
