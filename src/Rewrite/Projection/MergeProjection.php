<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\MergeActionKind;
use SqlSemantics\Clause\MergeClause;
use SqlSemantics\Clause\MergeWhenClause;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\GeneratedColumn\PgSqlGeneratedColumnProjector;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Rewrite\InsertRowProjectionPlanner;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;

/**
 * Projects a `MERGE` into every row the target holds afterwards.
 *
 * A source row takes the first `WHEN` clause whose kind (`MATCHED` or `NOT MATCHED`) and condition fit.
 * The result is the target rows no `UPDATE` or `DELETE` clause takes, the rows `UPDATE` clauses write, and
 * the rows `INSERT` clauses add. An `INSERT` clause that says `OVERRIDING USER VALUE` drops the values it writes
 * into identity columns (see {@see IdentityColumns}). `WHEN NOT MATCHED BY SOURCE` is not supported.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class MergeProjection
{
    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the projection of the rows a MERGE changes.
     *
     * @param IdentityColumns $identityColumns The identity columns of the target, whose values `OVERRIDING USER VALUE` drops
     */
    public function __construct(
        private ShadowRelations $relations,
        private ShadowIdentityAllocator $identities,
        private StatementTokens $tokens,
        private IdentityColumns $identityColumns = new IdentityColumns([]),
    ) {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the select of the rows the target holds after the merge.
     *
     * @throws UnsupportedSqlException
     */
    public function of(MergeClause $merge, SourceText $source, string $sql): WriteSelect
    {
        $table = $merge->target->name->name;
        $relation = $this->relations->get($table);
        if ($relation === null || isset($relation['viewSql'])) {
            throw new UnsupportedSqlException($sql, 'Cannot resolve MERGE target schema');
        }
        if ($this->relations->storage($table) !== $table) {
            throw new UnsupportedSqlException($sql, 'MERGE into a child partition is not supported');
        }
        $columns = array_values($relation['columns']);
        if ($columns === []) {
            throw new UnsupportedSqlException($sql, 'Cannot determine MERGE target columns');
        }
        foreach ($merge->whenClauses as $clause) {
            $tokens = $this->tokens->within($clause->span);
            if (($tokens[3] ?? null)?->name === 'BY' && ($tokens[4] ?? null)?->name === 'SOURCE') {
                throw new UnsupportedSqlException($sql, 'MERGE WHEN NOT MATCHED BY SOURCE is not supported');
            }
        }
        $qualifier = $this->quoter->quote($merge->target->alias ?? $table);
        $target = $this->quoter->quote($table) . ' AS ' . $qualifier;
        $sourceSql = $source->slice($merge->sourceSpan);
        $on = '(' . $source->slice($merge->onSpan) . ')';
        $conditions = $this->effectiveConditions($merge, $source);
        $parts = [$this->unchanged($merge, $columns, $target, $sourceSql, $on, $conditions)];
        foreach ($merge->whenClauses as $index => $clause) {
            if ($clause->action === MergeActionKind::Update) {
                $parts[] = $this->updated($clause, $table, $columns, $qualifier, $target, $sourceSql, $on, $conditions[$index], $source, $sql);
            } elseif ($clause->action === MergeActionKind::Insert) {
                $parts[] = $this->inserted($clause, $table, $columns, $target, $sourceSql, $on, $conditions[$index], $source, $sql);
            }
        }

        return new WriteSelect((new PgSqlGeneratedColumnProjector())->project(
            implode(' UNION ALL ', $parts),
            $columns,
            $relation['generatedExpressions'] ?? [],
        ));
    }

    /**
     * Returns, for each clause, the condition under which a row takes it: its own condition, and no
     * earlier clause of the same kind taking the row.
     *
     * @return list<string>
     */
    public function effectiveConditions(MergeClause $merge, SourceText $source): array
    {
        $prior = [true => [], false => []];
        $effective = [];
        foreach ($merge->whenClauses as $clause) {
            $condition = $clause->conditionSpan === null ? 'TRUE' : $source->slice($clause->conditionSpan);
            $predicate = '(' . $condition . ')';
            if ($prior[$clause->matched] !== []) {
                $predicate .= ' AND NOT (' . implode(' OR ', array_map(
                    static fn (string $previous): string => 'COALESCE((' . $previous . '), FALSE)',
                    $prior[$clause->matched],
                )) . ')';
            }
            $effective[] = $predicate;
            $prior[$clause->matched][] = $condition;
        }

        return $effective;
    }

    /**
     * @param list<string> $columns
     * @param list<string> $conditions
     */
    public function unchanged(MergeClause $merge, array $columns, string $target, string $sourceSql, string $on, array $conditions): string
    {
        $qualifier = $this->quoter->quote($merge->target->alias ?? $merge->target->name->name);
        $selects = array_map(fn (string $column): string => $qualifier . '.' . $this->quoter->quote($column) . ' AS ' . $this->quoter->quote($column), $columns);
        $modifications = [];
        foreach ($merge->whenClauses as $index => $clause) {
            if ($clause->matched && ($clause->action === MergeActionKind::Update || $clause->action === MergeActionKind::Delete)) {
                $modifications[] = 'EXISTS (SELECT 1 FROM ' . $sourceSql . ' WHERE ' . $on . ' AND (' . $conditions[$index] . '))';
            }
        }

        return 'SELECT ' . implode(', ', $selects) . ' FROM ' . $target
            . ($modifications === [] ? '' : ' WHERE NOT (' . implode(' OR ', $modifications) . ')');
    }

    /**
     * @param list<string> $columns
     */
    public function updated(MergeWhenClause $clause, string $table, array $columns, string $qualifier, string $target, string $sourceSql, string $on, string $condition, SourceText $source, string $sql): string
    {
        $assigned = (new AssignmentSelects($this->relations, $this->tokens))->of($clause->assignments, $table, $source, $sql);
        $selects = array_map(
            fn (string $column): string => ($assigned[$column] ?? $qualifier . '.' . $this->quoter->quote($column)) . ' AS ' . $this->quoter->quote($column),
            $columns,
        );

        return 'SELECT ' . implode(', ', $selects) . ' FROM ' . $target . ' JOIN ' . $sourceSql . ' ON ' . $on . ' WHERE ' . $condition;
    }

    /**
     * @param list<string> $columns
     * @throws UnsupportedSqlException
     */
    public function inserted(MergeWhenClause $clause, string $table, array $columns, string $target, string $sourceSql, string $on, string $condition, SourceText $source, string $sql): string
    {
        $listed = $clause->targetColumns !== [] ? $clause->targetColumns : array_slice($columns, 0, count($clause->valueSpans));
        if (count($listed) !== count($clause->valueSpans)) {
            throw new UnsupportedSqlException($sql, 'MERGE INSERT values count does not match column count');
        }
        $provided = [];
        $spans = [];
        $overridden = $this->identityColumns->overridden(IdentityColumns::overriding($this->tokens, $clause->span));
        foreach ($listed as $index => $column) {
            if (!in_array($column, $columns, true)) {
                throw new UnsupportedSqlException($sql, 'MERGE INSERT references an unknown target column');
            }
            if (in_array($column, $overridden, true)) {
                continue;
            }
            $tokens = $this->tokens->within($clause->valueSpans[$index]);
            if (count($tokens) !== 1 || $tokens[0]->name !== 'DEFAULT') {
                $provided[$column] = $source->slice($clause->valueSpans[$index]);
                $spans[$column] = $clause->valueSpans[$index];
            }
        }
        $relation = $this->relations->get($table) ?? [];
        foreach ($this->identities->allocateSelectStarts($table, $relation['identityStrategies'] ?? [], array_keys($provided), $relation['rows'] ?? []) as $column => $start) {
            $provided[$column] = $start . ' + ROW_NUMBER() OVER () - 1';
        }
        $values = new ColumnAssignment($this->relations, $this->tokens);
        $selects = [];
        foreach ((new InsertRowProjectionPlanner())->plan($columns, $provided, $relation['columnDefaults'] ?? []) as $projection) {
            $column = $projection->targetColumn();
            $span = isset($provided[$column]) ? ($spans[$column] ?? null) : null;
            $selects[] = $values->of($projection->providedExpression() ?? $projection->defaultExpressionValue() ?? 'NULL', $span, $table, $column, $sql) . ' AS ' . $this->quoter->quote($column);
        }

        return 'SELECT ' . implode(', ', $selects) . ' FROM ' . $sourceSql
            . ' WHERE NOT EXISTS (SELECT 1 FROM ' . $target . ' WHERE ' . $on . ') AND (' . $condition . ')';
    }
}
