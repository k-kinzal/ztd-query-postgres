<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\UpdateClause;
use SqlSemantics\Span;
use Tests\Fake\AnalyzedSql;
use Tests\Fake\Projections;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\ColumnAssignment;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

#[CoversClass(ColumnAssignment::class)]
final class ColumnAssignmentTest extends TestCase
{
    /**
     * @return iterable<string, array{string, string, string}>
     */
    public static function providerConversions(): iterable
    {
        yield 'a boolean column converts by the rules of AND' => ['flag', '0', '((0) AND TRUE)'];
        yield 'a VARCHAR column applies its length as an assignment' => ['code', "'ABCDEF'", 'pg_catalog."varchar"(CAST(\'ABCDEF\' AS VARCHAR), 9, false)'];
        yield 'a CHAR column applies its length as an assignment' => ['initial', "'a'", 'pg_catalog."bpchar"(CAST(\'a\' AS BPCHAR), 5, false)'];
        yield 'a number written to an integer column is cast' => ['id', '1.5', 'CAST(1.5 AS INTEGER)'];
        yield 'a boolean written to a text column is cast' => ['code', 'TRUE', 'pg_catalog."varchar"(CAST(TRUE AS VARCHAR), 9, false)'];
        yield 'a column without a type is left as it is' => ['untyped', '1', '1'];
    }

    #[DataProvider('providerConversions')]
    public function testOfConvertsTheValueWrittenToTheTypeOfItsColumn(string $column, string $value, string $expected): void
    {
        $sql = "UPDATE users SET $column = $value";
        $statement = AnalyzedSql::statement($sql);
        $update = $statement->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        self::assertSame($expected, (new ColumnAssignment(Projections::typed(), new StatementTokens($statement)))->of($value, $update->assignments[0]->valueSpan, 'users', $column, $sql));
    }

    /**
     * @return iterable<string, array{string, string, string}>
     */
    public static function providerMismatches(): iterable
    {
        yield 'a boolean into an integer' => ['id', 'TRUE', 'column "id" is of type integer but expression is of type boolean'];
        yield 'an integer into a date' => ['born', '-(1)', 'column "born" is of type date but expression is of type integer'];
        yield 'a bigint into a timestamp' => ['seen', '3000000000', 'column "seen" is of type timestamp with time zone but expression is of type bigint'];
        yield 'a numeric into an array' => ['scores', '1.5', 'column "scores" is of type integer[] but expression is of type numeric'];
        yield 'a number too large for a bigint into JSON' => ['doc', '99999999999999999999', 'column "doc" is of type jsonb but expression is of type numeric'];
    }

    #[DataProvider('providerMismatches')]
    public function testOfRefusesALiteralPostgreSqlCannotAssignToTheColumn(string $column, string $value, string $message): void
    {
        $sql = "UPDATE users SET $column = $value";
        $statement = AnalyzedSql::statement($sql);
        $update = $statement->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessage($message);

        (new ColumnAssignment(Projections::typed(), new StatementTokens($statement)))->of($value, $update->assignments[0]->valueSpan, 'users', $column, $sql);
    }

    public function testOfConvertsAValueTheStatementDoesNotWriteWithoutReadingIt(): void
    {
        $statement = AnalyzedSql::statement('SELECT 1');

        self::assertSame('((NULL) AND TRUE)', (new ColumnAssignment(Projections::typed(), new StatementTokens($statement)))->of('NULL', null, 'users', 'flag', 'SELECT 1'));
        self::assertSame('NULL', (new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)))->of('NULL', null, 'users', 'flag', 'SELECT 1'));
    }

    /**
     * @return iterable<string, array{string, string|null}>
     */
    public static function providerLiterals(): iterable
    {
        yield 'an integer' => ['0', 'integer'];
        yield 'a signed integer in parentheses' => ['(-(+1))', 'integer'];
        yield 'a whole number beyond four bytes' => ['3000000000', 'bigint'];
        yield 'the largest bigint' => ['9223372036854775807', 'bigint'];
        yield 'a whole number beyond eight bytes' => ['9223372036854775808', 'numeric'];
        yield 'a fraction' => ['1.5', 'numeric'];
        yield 'an exponent' => ['1e3', 'numeric'];
        yield 'TRUE' => ['TRUE', 'boolean'];
        yield 'FALSE in parentheses' => ['(FALSE)', 'boolean'];
        yield 'a negated boolean' => ['-TRUE', null];
        yield 'a string' => ["'1'", null];
        yield 'a parameter' => ['$1', null];
        yield 'an expression' => ['1 + 1', null];
        yield 'NULL' => ['NULL', null];
    }

    #[DataProvider('providerLiterals')]
    public function testLiteralTypeReadsTheTypeOfANumberOrABoolean(string $value, ?string $expected): void
    {
        $statement = AnalyzedSql::statement("SELECT $value");
        $tokens = new StatementTokens($statement);

        self::assertSame($expected, (new ColumnAssignment(new ShadowRelations([]), $tokens))->literalType($tokens->within(new Span(7, 7 + strlen($value)))));
    }

    /**
     * @return iterable<string, array{string, ColumnTypeFamily, string, bool}>
     */
    public static function providerAssignments(): iterable
    {
        yield 'a number to a numeric column' => ['bigint', ColumnTypeFamily::DECIMAL, 'NUMERIC(6,2)', true];
        yield 'a number to a real column' => ['integer', ColumnTypeFamily::FLOAT, 'REAL', true];
        yield 'a number to a character column' => ['integer', ColumnTypeFamily::STRING, 'CHAR(3)', true];
        yield 'a boolean to a text column' => ['boolean', ColumnTypeFamily::TEXT, 'TEXT', true];
        yield 'a number to a boolean column, which the server checks' => ['integer', ColumnTypeFamily::BOOLEAN, 'BOOLEAN', true];
        yield 'a number to a type ZTD does not know' => ['integer', ColumnTypeFamily::UNKNOWN, 'money', true];
        yield 'a boolean to a double column' => ['boolean', ColumnTypeFamily::DOUBLE, 'DOUBLE PRECISION', false];
        yield 'a number to a time column' => ['integer', ColumnTypeFamily::TIME, 'TIME', false];
        yield 'a number to a timestamp column' => ['integer', ColumnTypeFamily::DATETIME, 'TIMESTAMP', false];
        yield 'a number to a bytea column' => ['integer', ColumnTypeFamily::BINARY, 'BYTEA', false];
        yield 'a number to an array of numbers' => ['integer', ColumnTypeFamily::INTEGER, 'int4[]', false];
    }

    #[DataProvider('providerAssignments')]
    public function testAssignableFollowsTheAssignmentCastsOfPostgreSql(string $literal, ColumnTypeFamily $family, string $nativeType, bool $expected): void
    {
        $statement = AnalyzedSql::statement('SELECT 1');

        self::assertSame($expected, (new ColumnAssignment(new ShadowRelations([]), new StatementTokens($statement)))->assignable($literal, new ColumnDeclaration($family, $nativeType)));
    }
}
