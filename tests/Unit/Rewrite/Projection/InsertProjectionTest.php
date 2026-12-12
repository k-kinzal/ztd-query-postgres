<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\Projections;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\InsertProjection;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;

#[CoversClass(InsertProjection::class)]
final class InsertProjectionTest extends TestCase
{
    public function testOfSelectsEachInsertedRow(): void
    {
        $sql = "INSERT INTO users (name, flag) VALUES ('a', \$1), (DEFAULT, true)";
        [$projection, $insert, $statement] = Projections::insert($sql);

        $select = $projection->of($insert, SourceText::of($statement), $sql);

        self::assertSame(
            'SELECT CAST(1 AS INTEGER) AS "id", CAST(\'a\' AS TEXT) AS "name", CAST(COALESCE(NULLIF(CAST($1 AS TEXT), \'\'), \'false\') AS BOOLEAN) AS "flag"'
            . ' UNION ALL SELECT CAST(2 AS INTEGER) AS "id", CAST(\'anon\' AS TEXT) AS "name", CAST(true AS BOOLEAN) AS "flag"',
            $select->select,
        );
    }

    public function testProvidedPairsValuesWithColumnsAndRefusesAMismatch(): void
    {
        $sql = "INSERT INTO users VALUES (DEFAULT, 'a')";
        [$projection, $insert, $statement] = Projections::insert($sql);

        self::assertSame(['name' => "'a'"], $projection->provided($insert->valueRows[0]->valueSpans, [], ['id', 'name', 'flag'], SourceText::of($statement), 'users', $sql));

        $this->expectException(InvalidStatementException::class);
        $projection->provided($insert->valueRows[0]->valueSpans, ['id'], ['id', 'name', 'flag'], SourceText::of($statement), 'users', $sql);
    }

    public function testRowFillsDefaultsAndIdentities(): void
    {
        [$projection] = Projections::insert("INSERT INTO users (name) VALUES ('a')");

        self::assertSame('SELECT CAST(1 AS INTEGER) AS "id", CAST(\'anon\' AS TEXT) AS "name", CAST(NULL AS BOOLEAN) AS "flag"', $projection->row([], 'users', ['id', 'name', 'flag']));
    }

    public function testFromQueryNumbersTheColumnsOfTheQuery(): void
    {
        $sql = 'INSERT INTO users (name) SELECT name FROM users';
        [$projection, $insert, $statement] = Projections::insert($sql);

        $select = $projection->fromQuery($insert, SourceText::of($statement), 'users', ['id', 'name', 'flag'], ['name'], $sql);

        self::assertSame('SELECT 1 + ROW_NUMBER() OVER () - 1 AS "id", "__ztd_insert_0" AS "name", NULL AS "flag" FROM "__ztd_insert_source"', $select->select);
        self::assertSame(['"__ztd_insert_source" ("__ztd_insert_0") AS (SELECT name FROM users)'], $select->ctes);
    }

    public function testCastCastsToTheColumnType(): void
    {
        [$projection] = Projections::insert("INSERT INTO users (name) VALUES ('a')");

        self::assertSame("CAST('a' AS TEXT)", $projection->cast("'a'", false, 'users', 'name'));
        self::assertSame("'a'", $projection->cast("'a'", false, 'users', 'missing'));
        self::assertSame("CAST(COALESCE(NULLIF(CAST(\$1 AS TEXT), ''), 'false') AS BOOLEAN)", $projection->cast('$1', true, 'users', 'flag'));
    }
}
