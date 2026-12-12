<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\UpdateClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\AssignmentSelects;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(AssignmentSelects::class)]
final class AssignmentSelectsTest extends TestCase
{
    public function testOfReturnsTheExpressionOfEachAssignedColumn(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => [], 'columnDefaults' => ['name' => "'anon'"]]]);
        $sql = "UPDATE users SET name = DEFAULT, (id, name) = (SELECT 1, 'a'), id = id + 1";
        $statement = AnalyzedSql::onUsers($sql);
        $update = $statement->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        $assigned = (new AssignmentSelects($relations, new StatementTokens($statement)))->of($update->assignments, 'users', SourceText::of($statement), $sql);

        self::assertSame([
            'name' => '(SELECT "__ztd_row"."__ztd_row_1" FROM (SELECT 1, \'a\') AS "__ztd_row" ("__ztd_row_0", "__ztd_row_1"))',
            'id' => 'id + 1',
        ], $assigned);
    }

    public function testOfRefusesAnAssignmentToASubscript(): void
    {
        $sql = 'UPDATE users SET name[1] = 2';
        $statement = AnalyzedSql::statement($sql);
        $update = $statement->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        $this->expectException(UnsupportedSqlException::class);

        (new AssignmentSelects(new ShadowRelations([]), new StatementTokens($statement)))->of($update->assignments, 'users', SourceText::of($statement), $sql);
    }

    public function testFieldReadsOneFieldOfASubSelectRow(): void
    {
        $statement = AnalyzedSql::statement('SELECT 1');

        self::assertSame(
            '(SELECT "__ztd_row"."__ztd_row_0" FROM (SELECT 1, 2) AS "__ztd_row" ("__ztd_row_0", "__ztd_row_1"))',
            (new AssignmentSelects(new ShadowRelations([]), new StatementTokens($statement)))->field('(SELECT 1, 2)', ['a', 'b'], 'a'),
        );
    }
}
