<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Tests\Fake\Projections;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\MergeProjection;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;

#[CoversClass(MergeProjection::class)]
final class MergeProjectionTest extends TestCase
{
    #[TestWith(['pg-16.6'])]
    #[TestWith(['pg-17.2'])]
    public function testOfSelectsTheRowsTheTargetHoldsAfterTheMerge(string $grammar): void
    {
        $merge = 'MERGE INTO users t USING src s ON t.id = s.id WHEN MATCHED AND s.gone THEN DELETE WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)';
        [$projection, $clause, $statement] = Projections::merge($merge, $grammar);

        $select = $projection->of($clause, SourceText::of($statement), $merge);

        self::assertSame(
            'SELECT "t"."id" AS "id", "t"."name" AS "name" FROM "users" AS "t" WHERE NOT (EXISTS (SELECT 1 FROM src s WHERE (t.id = s.id) AND ((s.gone))) OR EXISTS (SELECT 1 FROM src s WHERE (t.id = s.id) AND ((TRUE) AND NOT (COALESCE((s.gone), FALSE)))))'
            . ' UNION ALL SELECT "t"."id" AS "id", s.name AS "name" FROM "users" AS "t" JOIN src s ON (t.id = s.id) WHERE (TRUE) AND NOT (COALESCE((s.gone), FALSE))'
            . ' UNION ALL SELECT s.id AS "id", \'anon\' AS "name" FROM src s WHERE NOT EXISTS (SELECT 1 FROM "users" AS "t" WHERE (t.id = s.id)) AND ((TRUE))',
            $select->select,
        );
    }

    public function testOfRefusesNotMatchedBySource(): void
    {
        $sql = 'MERGE INTO users t USING src s ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN DELETE';
        [$projection, $merge, $statement] = Projections::merge($sql);

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage('NOT MATCHED BY SOURCE');

        $projection->of($merge, SourceText::of($statement), $sql);
    }

    public function testEffectiveConditionsExcludeRowsAnEarlierClauseTook(): void
    {
        $merge = 'MERGE INTO users t USING src s ON t.id = s.id WHEN MATCHED AND s.gone THEN DELETE WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)';
        [$projection, $clause, $statement] = Projections::merge($merge);

        self::assertSame(['(s.gone)', '(TRUE) AND NOT (COALESCE((s.gone), FALSE))', '(TRUE)'], $projection->effectiveConditions($clause, SourceText::of($statement)));
    }

    public function testUnchangedKeepsTheRowsNoClauseModifies(): void
    {
        $sql = 'MERGE INTO users USING src s ON users.id = s.id WHEN NOT MATCHED THEN DO NOTHING';
        [$projection, $merge] = Projections::merge($sql);

        self::assertSame('SELECT "users"."id" AS "id", "users"."name" AS "name" FROM "users" AS "users"', $projection->unchanged($merge, ['id', 'name'], '"users" AS "users"', 'src s', '(users.id = s.id)', ['(TRUE)']));
    }

    public function testUpdatedSelectsTheMatchedRowsWithTheirAssignments(): void
    {
        $merge = 'MERGE INTO users t USING src s ON t.id = s.id WHEN MATCHED AND s.gone THEN DELETE WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)';
        [$projection, $clause, $statement] = Projections::merge($merge);

        self::assertSame(
            'SELECT "t"."id" AS "id", s.name AS "name" FROM "users" AS "t" JOIN src s ON (t.id = s.id) WHERE (TRUE)',
            $projection->updated($clause->whenClauses[1], 'users', ['id', 'name'], '"t"', '"users" AS "t"', 'src s', '(t.id = s.id)', '(TRUE)', SourceText::of($statement), $merge),
        );
    }

    public function testInsertedRefusesAValueCountMismatch(): void
    {
        $sql = 'MERGE INTO users t USING src s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id)';
        [$projection, $merge, $statement] = Projections::merge($sql);

        $this->expectException(UnsupportedSqlException::class);

        $projection->inserted($merge->whenClauses[0], 'users', ['id', 'name'], '"users" AS "t"', 'src s', '(t.id = s.id)', '(TRUE)', SourceText::of($statement), $sql);
    }
}
