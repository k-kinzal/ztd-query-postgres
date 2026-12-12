<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Partition;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Partition\PartitionClauses;
use ZtdQuery\Schema\Partition\TablePartitionKey;
use ZtdQuery\Schema\Partition\TablePartitionStrategy;

#[CoversClass(PartitionClauses::class)]
final class PartitionClausesTest extends TestCase
{
    public function testKeyReadsTheStrategyAndExpressions(): void
    {
        $clauses = new PartitionClauses();

        $key = $clauses->key(AnalyzedSql::statement('CREATE TABLE t (a INT, b TEXT) PARTITION BY RANGE (a, lower(b))'));

        self::assertSame(TablePartitionStrategy::Range, $key?->strategy);
        self::assertSame(['a', 'lower(b)'], $key->expressions);
        self::assertNull($clauses->key(AnalyzedSql::statement('CREATE TABLE t (a INT)')));
    }

    public function testParentReturnsThePartitionedTable(): void
    {
        $clauses = new PartitionClauses();

        self::assertSame('p', $clauses->parent(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p DEFAULT'))?->name->name);
        self::assertNull($clauses->parent(AnalyzedSql::statement('CREATE TABLE c (a INT)')));
    }

    public function testRelationRendersThePredicateOfTheBound(): void
    {
        $clauses = new PartitionClauses();
        $range = new TablePartitionKey(TablePartitionStrategy::Range, ['a']);
        $list = new TablePartitionKey(TablePartitionStrategy::List, ['a']);

        self::assertSame('(a) >= 1 AND (a) < 10', $clauses->relation(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES FROM (1) TO (10)'), 'p', $range)?->predicate);
        self::assertSame('((a) IN (1, 2) OR (a) IS NULL)', $clauses->relation(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES IN (1, 2, NULL)'), 'p', $list)?->predicate);
        self::assertNull($clauses->relation(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p DEFAULT'), 'p', $list)?->predicate);
        self::assertNull($clauses->relation(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES WITH (MODULUS 2, REMAINDER 0)'), 'p', $list));
    }

    public function testRangeRendersBothSidesOfARangeBound(): void
    {
        $clauses = new PartitionClauses();
        $key = new TablePartitionKey(TablePartitionStrategy::Range, ['a']);

        self::assertSame('(a) < 5', $clauses->range($key, [['MINVALUE', 'minvalue']], [['5', null]]));
        self::assertSame('TRUE', $clauses->range($key, [['MINVALUE', 'minvalue']], [['MAXVALUE', 'maxvalue']]));
        self::assertNull($clauses->range($key, [['MAXVALUE', 'maxvalue']], [['5', null]]));
    }

    public function testListRendersAListBoundOfOneColumn(): void
    {
        $clauses = new PartitionClauses();

        self::assertSame('(a) IS NULL', $clauses->list(new TablePartitionKey(TablePartitionStrategy::List, ['a']), [['NULL', 'null']]));
        self::assertNull($clauses->list(new TablePartitionKey(TablePartitionStrategy::List, ['a', 'b']), [['1', null]]));
    }

    public function testBoundaryRendersOneSideOfARange(): void
    {
        $clauses = new PartitionClauses();

        self::assertSame('ROW(a, b) >= ROW(1, 2)', $clauses->boundary(['a', 'b'], [['1', null], ['2', null]], '>=', 'minvalue'));
        self::assertNull($clauses->boundary(['a'], [['MINVALUE', 'minvalue']], '>=', 'minvalue'));
        self::assertFalse($clauses->boundary(['a', 'b'], [['1', null], ['MAXVALUE', 'maxvalue']], '>=', 'minvalue'));
        self::assertFalse($clauses->boundary(['a', 'b'], [['1', null]], '>=', 'minvalue'));
    }

    public function testValuesReadsTheTextAndSpecialWordOfEachValue(): void
    {
        $statement = AnalyzedSql::statement("CREATE TABLE c PARTITION OF p FOR VALUES FROM (MINVALUE, 'x') TO (\"maxvalue\", 1 + 1)");
        $lists = (new StatementTokens($statement))->nodes('expr_list');

        self::assertSame([['MINVALUE', 'minvalue'], ["'x'", null]], (new PartitionClauses())->values($statement, $lists[0]));
    }

    public function testItemsFlattensTheExpressionList(): void
    {
        $lists = (new StatementTokens(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES IN (1, 2, 3)')))->nodes('expr_list');

        self::assertCount(3, PartitionClauses::items($lists[0]));
    }

    public function testChildReturnsTheFirstChildOfAName(): void
    {
        $bound = (new StatementTokens(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES IN (1)')))->nodes('PartitionBoundSpec')[0];

        self::assertSame('expr_list', PartitionClauses::child($bound, 'expr_list')?->name);
        self::assertNull(PartitionClauses::child($bound, 'a_expr'));
    }

    public function testChildrenReturnsTheChildrenOfAName(): void
    {
        $bound = (new StatementTokens(AnalyzedSql::statement('CREATE TABLE c PARTITION OF p FOR VALUES FROM (1) TO (2)')))->nodes('PartitionBoundSpec')[0];

        self::assertCount(2, PartitionClauses::children($bound, 'expr_list'));
    }
}
