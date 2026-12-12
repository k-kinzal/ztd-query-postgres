<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Shadow;

use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlSemantics\Binding\TableReference;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;

/**
 * Samples shadowed tables the way `TABLESAMPLE` samples physical ones.
 *
 * A CTE cannot be sampled, so `items TABLESAMPLE BERNOULLI (p) REPEATABLE (s)` becomes a derived table that
 * keeps each row with probability `p` percent. `BERNOULLI` draws per row and `SYSTEM` once for the whole
 * table, as if it were one page. `REPEATABLE` seeds the draw, so the same seed returns the same rows.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class TableSamples
{
    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the reader of the TABLESAMPLE clauses of a statement.
     */
    public function __construct(private ShadowRelations $relations)
    {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the edits that replace each sampled shadowed table with its sample.
     *
     * @param list<TableReference> $shadowed
     *
     * @return list<array{Span, string}>
     */
    public function edits(Statement $statement, array $shadowed, StatementTokens $tokens): array
    {
        $edits = [];
        $index = 0;
        foreach ($tokens->nodes('table_ref') as $tableRef) {
            $sample = self::child($tableRef, 'tablesample_clause');
            $relation = self::child($tableRef, 'relation_expr');
            if ($sample === null || $relation === null) {
                continue;
            }
            $reference = $this->reference($shadowed, StatementTokens::span($relation));
            if ($reference === null) {
                continue;
            }
            $edits[] = [StatementTokens::span($tableRef), $this->replacement($statement, $reference, $tableRef, $sample, $index++)];
        }

        return $edits;
    }

    /**
     * Renders the derived table that samples one shadowed table.
     *
     * @throws UnsupportedSqlException
     */
    public function replacement(Statement $statement, TableReference $reference, Node $tableRef, Node $sample, int $index): string
    {
        $sql = $statement->toString();
        $table = $reference->name->name;
        $columns = $this->relations->columns($table) ?? [];
        if ($columns === []) {
            throw new UnsupportedSqlException($sql, "Cannot determine columns for TABLESAMPLE source '$table'");
        }
        $method = strtoupper(self::child($sample, 'func_name')?->tokens()[0]->text ?? '');
        if ($method !== 'BERNOULLI' && $method !== 'SYSTEM') {
            throw new UnsupportedSqlException($sql, "Unsupported TABLESAMPLE method '$method'");
        }
        $arguments = self::child($sample, 'expr_list');
        if ($arguments === null || count(self::children($arguments, 'a_expr')) !== 1 || self::child($arguments, 'expr_list') !== null) {
            throw new UnsupportedSqlException($sql, 'TABLESAMPLE takes one argument');
        }
        $percentage = StatementTokens::span($arguments)->slice($sql);
        $seed = self::child(self::child($sample, 'opt_repeatable_clause') ?? $sample, 'a_expr');
        $alias = self::child($tableRef, 'opt_alias_clause');

        $sourceAlias = $this->quoter->quote("__ztd_sample_source_$index");
        $parametersAlias = $this->quoter->quote("__ztd_sample_parameters_$index");
        $ordinal = $this->quoter->quote('__ztd_sample_ordinal');
        $percent = $this->quoter->quote('__ztd_sample_percentage');
        $seedColumn = $this->quoter->quote('__ztd_sample_seed');
        $columnList = implode(', ', array_map($this->quoter->quote(...), $columns));
        $seedSql = $seed === null ? 'random()' : 'CAST((' . StatementTokens::span($seed)->slice($sql) . ') AS DOUBLE PRECISION)';
        $sampleKey = $method === 'SYSTEM' ? '0' : "$sourceAlias.$ordinal";
        $randomValue = "((('x' || SUBSTRING(MD5(CAST($sampleKey AS TEXT) || ':' || "
            . "CAST($parametersAlias.$seedColumn AS TEXT)), 1, 8))::BIT(32)::BIGINT)::DOUBLE PRECISION "
            . '/ 4294967296.0) * 100';
        $valid = "$parametersAlias.$percent IS NOT NULL"
            . " AND $parametersAlias.$percent >= 0"
            . " AND $parametersAlias.$percent <= 100"
            . " AND $parametersAlias.$seedColumn IS NOT NULL";
        $invalid = "CAST('invalid sample argument: ' || COALESCE(CAST($parametersAlias.$percent AS TEXT), 'NULL') AS BOOLEAN)";
        $predicate = "CASE WHEN $valid THEN $randomValue < $parametersAlias.$percent ELSE $invalid END";
        $aliasSql = $alias !== null && $alias->span() !== null
            ? ' ' . StatementTokens::span($alias)->slice($sql)
            : ' AS ' . $this->quoter->quote($table);

        return '(SELECT ' . $columnList
            . ' FROM (SELECT ' . $columnList . ", ROW_NUMBER() OVER () AS $ordinal"
            . ' FROM ' . $this->quoter->quote($table) . ") AS $sourceAlias"
            . " CROSS JOIN (SELECT CAST(($percentage) AS DOUBLE PRECISION) AS $percent, "
            . "$seedSql AS $seedColumn) AS $parametersAlias"
            . " WHERE $predicate)$aliasSql";
    }

    /**
     * Finds the shadowed reference a relation names.
     *
     * @param list<TableReference> $shadowed
     */
    public function reference(array $shadowed, Span $relation): ?TableReference
    {
        foreach ($shadowed as $reference) {
            if ($relation->contains($reference->span) && $reference->span->contains($relation)) {
                return $reference;
            }
        }

        return null;
    }

    /**
     * Returns the first child of the node with the grammar symbol, or null when there is none.
     */
    public static function child(Node $node, string $name): ?Node
    {
        return self::children($node, $name)[0] ?? null;
    }

    /**
     * @return list<Node>
     */
    public static function children(Node $node, string $name): array
    {
        return array_values(array_filter(
            $node->children,
            static fn (Node|Token $child): bool => $child instanceof Node && $child->name === $name,
        ));
    }
}
