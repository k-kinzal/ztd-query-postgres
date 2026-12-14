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
            'SELECT CAST(1 AS INTEGER) AS "id", CAST(\'a\' AS TEXT) AS "name", (($1) AND TRUE) AS "flag"'
            . ' UNION ALL SELECT CAST(2 AS INTEGER) AS "id", CAST(\'anon\' AS TEXT) AS "name", ((true) AND TRUE) AS "flag"',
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

        self::assertSame('SELECT CAST(1 AS INTEGER) AS "id", CAST(\'anon\' AS TEXT) AS "name", ((NULL) AND TRUE) AS "flag"', $projection->row([], 'users', ['id', 'name', 'flag'], ''));
    }

    public function testFromQueryNumbersTheColumnsOfTheQuery(): void
    {
        $sql = "INSERT INTO users (name, flag) SELECT name, 't' FROM users";
        [$projection, $insert, $statement] = Projections::insert($sql);

        $select = $projection->fromQuery($insert, SourceText::of($statement), 'users', ['id', 'name', 'flag'], ['name', 'flag'], $sql);

        self::assertSame('SELECT CAST(1 + ROW_NUMBER() OVER () - 1 AS INTEGER) AS "id", CAST("__ztd_insert_0" AS TEXT) AS "name", CAST("__ztd_insert_1" AS BOOLEAN) AS "flag" FROM "__ztd_insert_source"', $select->select);
        self::assertSame(['"__ztd_insert_source" ("__ztd_insert_0", "__ztd_insert_1") AS (SELECT name, \'t\' FROM users)'], $select->ctes);
    }

    public function testOfRefusesABooleanWrittenToAnIntegerColumn(): void
    {
        $sql = 'INSERT INTO users (id, flag) VALUES (TRUE, FALSE)';
        [$projection, $insert, $statement] = Projections::insert($sql);

        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessage('column "id" is of type integer but expression is of type boolean');

        $projection->of($insert, SourceText::of($statement), $sql);
    }

    public function testOfDropsTheValuesWrittenIntoOverriddenColumns(): void
    {
        $sql = "INSERT INTO users (id, name) VALUES (10, 'a'), (DEFAULT, 'b')";
        [$projection, $insert, $statement] = Projections::insert($sql);

        $select = $projection->of($insert, SourceText::of($statement), $sql, ['id']);

        self::assertSame(
            'SELECT CAST(1 AS INTEGER) AS "id", CAST(\'a\' AS TEXT) AS "name", ((NULL) AND TRUE) AS "flag"'
            . ' UNION ALL SELECT CAST(2 AS INTEGER) AS "id", CAST(\'b\' AS TEXT) AS "name", ((NULL) AND TRUE) AS "flag"',
            $select->select,
        );
    }

    public function testFromQueryReadsNoFieldIntoAnOverriddenColumn(): void
    {
        $sql = "INSERT INTO users (id, name) SELECT 10, 'a'";
        [$projection, $insert, $statement] = Projections::insert($sql);

        $select = $projection->of($insert, SourceText::of($statement), $sql, ['id']);

        self::assertSame('SELECT CAST(1 + ROW_NUMBER() OVER () - 1 AS INTEGER) AS "id", CAST("__ztd_insert_1" AS TEXT) AS "name", ((NULL) AND TRUE) AS "flag" FROM "__ztd_insert_source"', $select->select);
        self::assertSame(['"__ztd_insert_source" ("__ztd_insert_0", "__ztd_insert_1") AS (SELECT 10, \'a\')'], $select->ctes);
    }
}
