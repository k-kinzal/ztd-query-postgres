<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Shadow;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlParser\Parser\Node;
use Tests\Fake\AnalyzedSql;
use Tests\Fake\Shadows;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowEdits;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\TableSamples;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(TableSamples::class)]
final class TableSamplesTest extends TestCase
{
    public function testEditsReplacesEachSampledShadowedTable(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => []]]);
        $sql = 'SELECT * FROM users u TABLESAMPLE BERNOULLI (50) REPEATABLE (1), other o TABLESAMPLE SYSTEM (10)';
        $statement = AnalyzedSql::onUsers($sql);
        $tokens = new StatementTokens($statement);

        $edits = (new TableSamples($relations))->edits($statement, (new ShadowEdits($relations))->shadowedReferences($statement), $tokens);

        self::assertCount(1, $edits);
        self::assertSame('users u TABLESAMPLE BERNOULLI (50) REPEATABLE (1)', $edits[0][0]->slice($sql));
        self::assertStringStartsWith('(SELECT "id", "name" FROM (SELECT "id", "name", ROW_NUMBER() OVER () AS "__ztd_sample_ordinal" FROM "users")', $edits[0][1]);
        self::assertStringContainsString('CAST((1) AS DOUBLE PRECISION) AS "__ztd_sample_seed"', $edits[0][1]);
        self::assertStringEndsWith(') u', $edits[0][1]);
    }

    public function testReplacementRefusesAnUnknownSamplingMethod(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => []]]);
        $statement = AnalyzedSql::onUsers('SELECT * FROM users TABLESAMPLE system_rows (5)');
        [$tableRef, $sample] = Shadows::sampled($statement);
        $reference = (new ShadowEdits($relations))->shadowedReferences($statement)[0];

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage("Unsupported TABLESAMPLE method 'SYSTEM_ROWS'");

        (new TableSamples($relations))->replacement($statement, $reference, $tableRef, $sample, 0);
    }

    public function testReplacementRefusesMoreThanOneArgument(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []]]);
        $statement = AnalyzedSql::onUsers('SELECT * FROM users TABLESAMPLE SYSTEM (5, 6)');
        [$tableRef, $sample] = Shadows::sampled($statement);
        $reference = (new ShadowEdits($relations))->shadowedReferences($statement)[0];

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage('TABLESAMPLE takes one argument');

        (new TableSamples($relations))->replacement($statement, $reference, $tableRef, $sample, 0);
    }

    public function testReferenceFindsTheReferenceARelationNames(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []]]);
        $statement = AnalyzedSql::onUsers('SELECT * FROM users TABLESAMPLE SYSTEM (5)');
        [$tableRef] = Shadows::sampled($statement);
        $shadowed = (new ShadowEdits($relations))->shadowedReferences($statement);
        $relation = TableSamples::child($tableRef, 'relation_expr');
        self::assertNotNull($relation);

        self::assertSame($shadowed[0], (new TableSamples($relations))->reference($shadowed, StatementTokens::span($relation)));
        self::assertNull((new TableSamples($relations))->reference([], StatementTokens::span($relation)));
    }

    public function testChildReturnsTheFirstChildOfTheSymbol(): void
    {
        [$tableRef] = Shadows::sampled(AnalyzedSql::statement('SELECT * FROM users TABLESAMPLE SYSTEM (5)'));

        self::assertSame('relation_expr', TableSamples::child($tableRef, 'relation_expr')?->name);
        self::assertNull(TableSamples::child($tableRef, 'select_with_parens'));
    }

    public function testChildrenListsTheChildrenOfTheSymbol(): void
    {
        $list = AnalyzedSql::statement('SELECT * FROM users TABLESAMPLE SYSTEM (5, 6)')->tree()->find('expr_list')[0];

        self::assertSame(['a_expr'], array_map(static fn (Node $child): string => $child->name, TableSamples::children($list, 'a_expr')));
        self::assertCount(1, TableSamples::children($list, 'expr_list'));
    }
}
