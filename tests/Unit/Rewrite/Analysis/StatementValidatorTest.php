<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\StatementValidator;

#[CoversClass(StatementValidator::class)]
final class StatementValidatorTest extends TestCase
{
    public function testAssertKnownTablesRejectsAnUnknownTable(): void
    {
        $validator = new StatementValidator();
        $validator->assertKnownTables(AnalyzedSql::onUsers('SELECT nope FROM users'), 'SELECT nope FROM users');

        $this->expectException(UnknownSchemaException::class);
        $this->expectExceptionMessage('missing');

        $validator->assertKnownTables(AnalyzedSql::onUsers('SELECT * FROM missing'), 'SELECT * FROM missing');
    }

    public function testAssertValidRefusesTheFirstError(): void
    {
        $validator = new StatementValidator();
        $validator->assertValid(AnalyzedSql::onUsers('UPDATE users SET name = 1'), 'UPDATE users SET name = 1');

        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessage('Column "nope" of relation "users" does not exist');

        $validator->assertValid(AnalyzedSql::onUsers('UPDATE users SET nope = 1'), 'UPDATE users SET nope = 1');
    }

    public function testAssertValidReportsAnUnknownTableAsUnknownSchema(): void
    {
        $this->expectException(UnknownSchemaException::class);

        (new StatementValidator())->assertValid(AnalyzedSql::onUsers('DELETE FROM missing'), 'DELETE FROM missing');
    }

    public function testAssertNoMissingTableRefusesAStatementOnAMissingTable(): void
    {
        $this->expectException(InvalidStatementException::class);

        (new StatementValidator())->assertNoMissingTable(AnalyzedSql::onUsers('CREATE VIEW v AS SELECT * FROM missing'), 'CREATE VIEW v AS SELECT * FROM missing');
    }

    public function testErrorsListsTheErrorDiagnostics(): void
    {
        $validator = new StatementValidator();

        self::assertSame([], $validator->errors(AnalyzedSql::onUsers('SELECT id FROM users')));
        self::assertCount(1, $validator->errors(AnalyzedSql::onUsers('SELECT * FROM missing')));
    }

    public function testMissingTableNamesTheFirstUnresolvedTable(): void
    {
        self::assertSame('missing', (new StatementValidator())->missingTable(AnalyzedSql::onUsers('SELECT * FROM users, missing, other')));
    }

    public function testAssertInsertableRefusesAnInsertInASessionThatKnowsNoRelation(): void
    {
        $this->expectException(UnknownSchemaException::class);
        $this->expectExceptionMessage('Unknown table: nosuch');

        (new StatementValidator())->assertInsertable(AnalyzedSql::statement('INSERT INTO nosuch (id) VALUES (1)'), 'INSERT INTO nosuch (id) VALUES (1)', false);
    }

    public function testAssertInsertableLeavesAnInsertToAssertValidWhereTheSessionKnowsItsRelations(): void
    {
        $statement = AnalyzedSql::onUsers('INSERT INTO users (id) VALUES (1)');

        (new StatementValidator())->assertInsertable($statement, 'INSERT INTO users (id) VALUES (1)', true);

        self::assertCount(1, $statement->writeClauses());
    }
}
