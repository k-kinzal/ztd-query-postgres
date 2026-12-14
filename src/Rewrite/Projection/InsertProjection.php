<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\InsertSourceKind;
use SqlSemantics\Span;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Rewrite\InsertRowProjectionPlanner;
use ZtdQuery\Rewrite\InsertSelectProjectionPlanner;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;

/**
 * Projects an `INSERT` into the rows it inserts.
 *
 * Each row lists every column of the table: the value written for it, or the column's default, or the next
 * identity value, or NULL, converted to the column's type as an assignment converts it (see {@see ColumnAssignment}).
 * `DEFAULT` written as a value is the default. Under `OVERRIDING USER VALUE` the values written into identity
 * columns are dropped, so those columns are numbered as if the INSERT wrote none (see {@see IdentityColumns}).
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class InsertProjection
{
    private const SOURCE = '__ztd_insert_source';

    private PgSqlIdentifierQuoter $quoter;

    private ColumnAssignment $values;

    /** @var array<string, Span> Where the row being projected writes each column it provides */
    private array $spans = [];

    /**
     * Creates the projection of the rows an INSERT adds.
     */
    public function __construct(
        private ShadowRelations $relations,
        private ShadowIdentityAllocator $identities,
        private StatementTokens $tokens,
    ) {
        $this->quoter = new PgSqlIdentifierQuoter();
        $this->values = new ColumnAssignment($relations, $tokens);
    }

    /**
     * Returns the select of the inserted rows.
     *
     * @param list<string> $overridden The columns whose written values the INSERT drops
     * @throws UnsupportedSqlException
     * @throws InvalidStatementException When a value cannot be assigned to its column.
     */
    public function of(InsertClause $insert, SourceText $source, string $sql, array $overridden = []): WriteSelect
    {
        $table = $insert->target->name->name;
        $tableColumns = $this->relations->columns($table) ?? $insert->targetColumns;
        if ($tableColumns === []) {
            throw new UnsupportedSqlException($sql, 'Cannot determine columns');
        }
        $listed = $insert->targetColumns;

        return match ($insert->sourceKind) {
            InsertSourceKind::Query => $this->fromQuery($insert, $source, $table, $tableColumns, $listed !== [] ? $listed : $tableColumns, $sql, $overridden),
            InsertSourceKind::DefaultValues => new WriteSelect($this->row([], $table, $tableColumns, $sql)),
            InsertSourceKind::Values => new WriteSelect(implode(' UNION ALL ', array_map(
                fn ($row): string => $this->row(array_diff_key(
                    $this->provided($row->valueSpans, $listed, $tableColumns, $source, $table, $sql),
                    array_flip($overridden),
                ), $table, $tableColumns, $sql),
                $insert->valueRows,
            ))),
            InsertSourceKind::Assignments => throw new UnsupportedSqlException($sql, 'Insert statement has no values to project'),
        };
    }

    /**
     * Pairs the values of one row with the columns they are written to; `DEFAULT` provides nothing.
     *
     * @param list<Span> $values
     * @param list<string> $listed
     * @param list<string> $tableColumns
     *
     * @return array<string, string>
     * @throws InvalidStatementException
     */
    public function provided(array $values, array $listed, array $tableColumns, SourceText $source, string $table, string $sql): array
    {
        $columns = $listed !== [] ? $listed : array_slice($tableColumns, 0, count($values));
        if (count($values) !== count($columns)) {
            throw new InvalidStatementException($sql, 'column_count_mismatch', sprintf(
                '%d values for %d columns of %s.',
                count($values),
                count($columns),
                $table,
            ));
        }
        $provided = [];
        $this->spans = [];
        foreach ($columns as $index => $column) {
            $value = $values[$index];
            $tokens = $this->tokens->within($value);
            if (count($tokens) === 1 && $tokens[0]->name === 'DEFAULT') {
                continue;
            }
            $provided[$column] = $source->slice($value);
            $this->spans[$column] = $value;
        }

        return $provided;
    }

    /**
     * Renders one inserted row; the values provided are those {@see provided()} paired last.
     *
     * @param array<string, string> $provided
     * @param list<string> $tableColumns
     * @throws InvalidStatementException When a value cannot be assigned to its column.
     */
    public function row(array $provided, string $table, array $tableColumns, string $sql): string
    {
        $relation = $this->relations->get($table);
        $defaults = $relation === null || isset($relation['viewSql']) ? [] : ($relation['columnDefaults'] ?? []);
        $strategies = $relation === null || isset($relation['viewSql']) ? [] : ($relation['identityStrategies'] ?? []);
        $existing = $relation === null || isset($relation['viewSql']) ? [] : $relation['rows'];
        $generated = $this->identities->allocateMissing($this->relations->storage($table), $strategies, array_keys($provided), $existing);
        $selects = [];
        foreach ((new InsertRowProjectionPlanner())->plan($tableColumns, $provided, $defaults, $generated) as $projection) {
            $expression = $projection->providedExpression()
                ?? $projection->defaultExpressionValue()
                ?? ($projection->generatedIdentityValue() !== null ? (string) $projection->generatedIdentityValue() : 'NULL');
            $column = $projection->targetColumn();
            $span = isset($provided[$column]) ? ($this->spans[$column] ?? null) : null;
            $selects[] = $this->values->of($expression, $span, $table, $column, $sql) . ' AS ' . $this->quoter->quote($column);
        }

        return 'SELECT ' . implode(', ', $selects);
    }

    /**
     * Projects `INSERT ... SELECT` through a CTE whose columns are numbered.
     *
     * A column whose value the INSERT drops reads no field of the query.
     *
     * @param list<string> $tableColumns
     * @param list<string> $sourceColumns
     * @param list<string> $overridden The columns whose written values the INSERT drops
     * @throws UnsupportedSqlException
     * @throws InvalidStatementException When a value cannot be assigned to its column.
     */
    public function fromQuery(InsertClause $insert, SourceText $source, string $table, array $tableColumns, array $sourceColumns, string $sql, array $overridden = []): WriteSelect
    {
        if ($insert->querySpan === null) {
            throw new UnsupportedSqlException($sql, 'Failed to extract SELECT from INSERT ... SELECT');
        }
        $relation = $this->relations->get($table);
        $defaults = $relation === null || isset($relation['viewSql']) ? [] : ($relation['columnDefaults'] ?? []);
        $strategies = $relation === null || isset($relation['viewSql']) ? [] : ($relation['identityStrategies'] ?? []);
        $existing = $relation === null || isset($relation['viewSql']) ? [] : $relation['rows'];
        $written = array_filter($sourceColumns, static fn (string $column): bool => !in_array($column, $overridden, true));
        $starts = $this->identities->allocateSelectStarts($this->relations->storage($table), $strategies, array_values($written), $existing);
        $sourceName = $this->quoter->quote(self::SOURCE);
        $selects = [];
        foreach ((new InsertSelectProjectionPlanner())->plan($tableColumns, $written, $defaults, $starts) as $projection) {
            $index = $projection->sourceIndex();
            $start = $projection->generatedIdentityStart();
            $expression = match (true) {
                $index !== null => $this->quoter->quote('__ztd_insert_' . $index),
                $start !== null => $start . ' + ROW_NUMBER() OVER () - 1',
                default => $projection->defaultExpressionValue() ?? 'NULL',
            };
            $selects[] = $this->values->of($expression, null, $table, $projection->targetColumn(), $sql, $index !== null) . ' AS ' . $this->quoter->quote($projection->targetColumn());
        }
        $aliases = array_map(fn (int $index): string => $this->quoter->quote('__ztd_insert_' . $index), array_keys($sourceColumns));

        return new WriteSelect(
            'SELECT ' . implode(', ', $selects) . ' FROM ' . $sourceName,
            [$sourceName . ' (' . implode(', ', $aliases) . ') AS (' . $source->slice($insert->querySpan) . ')'],
        );
    }
}
