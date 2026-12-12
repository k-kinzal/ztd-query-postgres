<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Mutation\Upsert;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\Projections;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Upsert\UpsertExpressions;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Shadow\Mutation\UpsertColumnSource;
use ZtdQuery\Shadow\Mutation\UpsertExpression;

#[CoversClass(UpsertExpressions::class)]
final class UpsertExpressionsTest extends TestCase
{
    public function testAtReadsTheExpressionOfASpan(): void
    {
        [$expressions, $insert] = Projections::upsert('id = (t.id + excluded.id * 2) % 5');

        $value = $expressions->at($insert->upsert?->assignments[0]->valueSpan ?? self::fail());

        self::assertSame(3, $value?->evaluate(['id' => 1], ['id' => 6], 'users'));
    }

    public function testAtReturnsNullForAnExpressionItCannotEvaluate(): void
    {
        [$expressions, $insert] = Projections::upsert('name = lower(excluded.name)');

        self::assertNull($expressions->at($insert->upsert?->assignments[0]->valueSpan ?? self::fail()));
    }

    public function testExpressionReadsUnaryAndComparisonOperators(): void
    {
        [$expressions, $insert, $statement] = Projections::upsert("name = 'x' WHERE NOT (t.id <> -excluded.id) AND t.name >= 'a'");
        $node = (new StatementTokens($statement))->node('a_expr', $insert->upsert->whereSpan ?? self::fail());
        self::assertNotNull($node);

        $predicate = $expressions->expression($node);

        self::assertTrue($predicate->matches(['id' => -2, 'name' => 'b'], ['id' => 2], 'users'));
        self::assertFalse($predicate->matches(['id' => 1, 'name' => 'b'], ['id' => 2], 'users'));
    }

    public function testOperandReadsConstantsAndColumns(): void
    {
        [$expressions, , $statement] = Projections::upsert('name = excluded.name');
        $tokens = new StatementTokens($statement);

        self::assertEquals(UpsertExpression::literal(7), $expressions->operand($tokens->nodes('AexprConst')[0]));
        self::assertEquals(UpsertExpression::column(UpsertColumnSource::Incoming, 'name'), $expressions->operand($tokens->nodes('columnref')[0]));
    }

    public function testConstantReadsPlainLiterals(): void
    {
        [$expressions, , $statement] = Projections::upsert("name = 'x''y'");
        $constants = (new StatementTokens($statement))->nodes('AexprConst');

        self::assertEquals(UpsertExpression::literal("x'y"), $expressions->constant($constants[2]));
    }

    public function testColumnReadsTheExistingOrIncomingRow(): void
    {
        [$expressions, , $statement] = Projections::upsert('name = excluded.name || t.name || name');
        $columns = (new StatementTokens($statement))->nodes('columnref');

        self::assertEquals(UpsertExpression::column(UpsertColumnSource::Incoming, 'name'), $expressions->column($columns[0]));
        self::assertEquals(UpsertExpression::column(UpsertColumnSource::Existing, 'name'), $expressions->column($columns[1]));
        self::assertEquals(UpsertExpression::column(UpsertColumnSource::Existing, 'name'), $expressions->column($columns[2]));
    }

    public function testUnsupportedRefusesTheStatement(): void
    {
        [$expressions] = Projections::upsert("name = 'x'");

        $failure = $expressions->unsupported();

        self::assertStringContainsString('Unsupported UPSERT expression', $failure->getMessage());
    }
}
