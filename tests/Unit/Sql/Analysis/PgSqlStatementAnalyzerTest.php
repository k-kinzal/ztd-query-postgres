<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;

#[CoversClass(PgSqlStatementAnalyzer::class)]
final class PgSqlStatementAnalyzerTest extends TestCase
{
    public function testSemanticsIsSharedByAnalyzersOfTheSameDialect(): void
    {
        self::assertSame((new PgSqlStatementAnalyzer('pg-17.2'))->semantics(), (new PgSqlStatementAnalyzer('pg-17.2'))->semantics());
        self::assertNotSame((new PgSqlStatementAnalyzer('pg-16.6'))->semantics(), (new PgSqlStatementAnalyzer('pg-17.2'))->semantics());
    }

    public function testAnalyzeReadsExactlyOneStatement(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();

        self::assertSame('SELECT 1;', $analyzer->analyze('SELECT 1;')?->toString());
        self::assertNull($analyzer->analyze('SELECT 1; SELECT 2'));
        self::assertNull($analyzer->analyze('-- nothing'));
        self::assertNull($analyzer->analyze('SELEC 1'));
    }

    public function testFailureExplainsWhyAStatementCannotBeRead(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();

        self::assertNotNull($analyzer->failure('SELEC 1'));
        self::assertNull($analyzer->failure('SELECT 1'));
    }

    public function testSplitSeparatesStatementsWithoutTheirTerminators(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();

        self::assertSame(["SELECT ';'", 'SELECT $$a;b$$', 'SELECT 2'], $analyzer->split("SELECT ';'; SELECT \$\$a;b\$\$;\n-- done\nSELECT 2;"));
        self::assertSame([], $analyzer->split('  '));
    }

    public function testHasTokensIgnoresWhitespaceCommentsAndTerminators(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();

        self::assertFalse($analyzer->hasTokens(" /* c */ ;\n"));
        self::assertTrue($analyzer->hasTokens('SELECT 1'));
        self::assertTrue($analyzer->hasTokens('SELEC 1'));
    }
}
