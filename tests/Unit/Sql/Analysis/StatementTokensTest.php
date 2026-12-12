<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Span;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(StatementTokens::class)]
final class StatementTokensTest extends TestCase
{
    public function testWithinReturnsTheTokensInsideASpan(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT a /* c */ , b'));

        self::assertSame(['a', ','], array_map(static fn ($token): string => $token->text, $tokens->within(new Span(7, 18))));
    }

    public function testBeforeReturnsTheTokenEndingBeforeASpan(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT (a)'));

        self::assertSame('(', $tokens->before(new Span(8, 9))?->text);
        self::assertNull($tokens->before(new Span(0, 6)));
    }

    public function testAfterReturnsTheTokenStartingAfterASpan(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT (a)'));

        self::assertSame(')', $tokens->after(new Span(8, 9))?->text);
        self::assertNull($tokens->after(new Span(0, 10)));
    }

    public function testParenthesizedWidensASpanToItsParentheses(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT (a), b'));

        self::assertSame('(a)', $tokens->parenthesized(new Span(8, 9))->slice('SELECT (a), b'));
        self::assertSame('b', $tokens->parenthesized(new Span(12, 13))->slice('SELECT (a), b'));
    }

    public function testNodesReturnsTheNodesHoldingATokenOfAName(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT 1 FROM t'));

        self::assertCount(1, $tokens->nodes('from_clause'));
        self::assertSame([], $tokens->nodes('where_clause'));
    }

    public function testNodeReturnsTheNodeSpanningExactlyASpan(): void
    {
        $tokens = new StatementTokens(AnalyzedSql::statement('SELECT a + 1'));

        self::assertSame('a_expr', $tokens->node('a_expr', new Span(7, 12))?->name);
        self::assertNull($tokens->node('a_expr', new Span(7, 10)));
    }

    public function testStatementNodeSkipsTheWrappingRules(): void
    {
        self::assertSame('TransactionStmtLegacy', (new StatementTokens(AnalyzedSql::statement('END')))->statementNode()?->name);
        self::assertSame('InsertStmt', (new StatementTokens(AnalyzedSql::statement('INSERT INTO t VALUES (1)')))->statementNode()?->name);
    }

    public function testStatementCountCountsStatementsHoldingAToken(): void
    {
        self::assertSame(1, (new StatementTokens(AnalyzedSql::statement('SELECT 1;')))->statementCount());
    }

    public function testSpanReturnsTheSpanOfANodeOrAToken(): void
    {
        $statement = AnalyzedSql::statement('SELECT a');
        $tokens = new StatementTokens($statement);

        self::assertSame('a', StatementTokens::span($tokens->within(new Span(7, 8))[0])->slice('SELECT a'));
        self::assertSame('SELECT a', StatementTokens::span($tokens->nodes('SelectStmt')[0])->slice('SELECT a'));
    }
}
