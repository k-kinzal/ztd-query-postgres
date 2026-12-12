<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\InsertSourceKind;
use SqlSemantics\Span;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\CastRenderer;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Rewrite\InsertRowProjectionPlanner;
use ZtdQuery\Rewrite\InsertSelectProjectionPlanner;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

/**
 * Projects an `INSERT` into the rows it inserts.
 *
 * Each row lists every column of the table: the value written for it, cast to the column's type, or the
 * column's default, or the next identity value, or NULL. `DEFAULT` written as a value is the default.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class InsertProjection
{
    private const SOURCE = '__ztd_insert_source';

    private PgSqlIdentifierQuoter $quoter;

    /** @var array<string, true> Values that are a lone parameter */
    private array $parameters = [];

    /**
     * Creates the projection of the rows an INSERT adds.
     */
    public function __construct(
        private ShadowRelations $relations,
        private ShadowIdentityAllocator $identities,
        private CastRenderer $castRenderer,
        private StatementTokens $tokens,
    ) {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the select of the inserted rows.
     *
     * @throws UnsupportedSqlException
     */
    public function of(InsertClause $insert, SourceText $source, string $sql): WriteSelect
    {
        $table = $insert->target->name->name;
        $tableColumns = $this->relations->columns($table) ?? $insert->targetColumns;
        if ($tableColumns === []) {
            throw new UnsupportedSqlException($sql, 'Cannot determine columns');
        }
        $listed = $insert->targetColumns;

        return match ($insert->sourceKind) {
            InsertSourceKind::Query => $this->fromQuery($insert, $source, $table, $tableColumns, $listed !== [] ? $listed : $tableColumns, $sql),
            InsertSourceKind::DefaultValues => new WriteSelect($this->row([], $table, $tableColumns)),
            InsertSourceKind::Values => new WriteSelect(implode(' UNION ALL ', array_map(
                fn ($row): string => $this->row($this->provided($row->valueSpans, $listed, $tableColumns, $source, $table, $sql), $table, $tableColumns),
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
        foreach ($columns as $index => $column) {
            $value = $values[$index];
            $tokens = $this->tokens->within($value);
            if (count($tokens) === 1 && $tokens[0]->name === 'DEFAULT') {
                continue;
            }
            $provided[$column] = $source->slice($value);
            if (count($tokens) === 1 && $tokens[0]->name === 'PARAM') {
                $this->parameters[$provided[$column]] = true;
            }
        }

        return $provided;
    }

    /**
     * Renders one inserted row.
     *
     * @param array<string, string> $provided
     * @param list<string> $tableColumns
     */
    public function row(array $provided, string $table, array $tableColumns): string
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
            $selects[] = $this->cast($expression, isset($provided[$column], $this->parameters[$expression]), $table, $column) . ' AS ' . $this->quoter->quote($column);
        }

        return 'SELECT ' . implode(', ', $selects);
    }

    /**
     * Projects `INSERT ... SELECT` through a CTE whose columns are numbered.
     *
     * @param list<string> $tableColumns
     * @param list<string> $sourceColumns
     * @throws UnsupportedSqlException
     */
    public function fromQuery(InsertClause $insert, SourceText $source, string $table, array $tableColumns, array $sourceColumns, string $sql): WriteSelect
    {
        if ($insert->querySpan === null) {
            throw new UnsupportedSqlException($sql, 'Failed to extract SELECT from INSERT ... SELECT');
        }
        $relation = $this->relations->get($table);
        $defaults = $relation === null || isset($relation['viewSql']) ? [] : ($relation['columnDefaults'] ?? []);
        $strategies = $relation === null || isset($relation['viewSql']) ? [] : ($relation['identityStrategies'] ?? []);
        $existing = $relation === null || isset($relation['viewSql']) ? [] : $relation['rows'];
        $starts = $this->identities->allocateSelectStarts($this->relations->storage($table), $strategies, $sourceColumns, $existing);
        $sourceName = $this->quoter->quote(self::SOURCE);
        $selects = [];
        foreach ((new InsertSelectProjectionPlanner())->plan($tableColumns, $sourceColumns, $defaults, $starts) as $projection) {
            $index = $projection->sourceIndex();
            $start = $projection->generatedIdentityStart();
            $expression = match (true) {
                $index !== null => $this->quoter->quote('__ztd_insert_' . $index),
                $start !== null => $start . ' + ROW_NUMBER() OVER () - 1',
                default => $projection->defaultExpressionValue() ?? 'NULL',
            };
            $selects[] = $expression . ' AS ' . $this->quoter->quote($projection->targetColumn());
        }
        $aliases = array_map(fn (int $index): string => $this->quoter->quote('__ztd_insert_' . $index), array_keys($sourceColumns));

        return new WriteSelect(
            'SELECT ' . implode(', ', $selects) . ' FROM ' . $sourceName,
            [$sourceName . ' (' . implode(', ', $aliases) . ') AS (' . $source->slice($insert->querySpan) . ')'],
        );
    }

    /**
     * Casts a written value to the type of its column. A lone parameter written to a boolean column reads
     * the empty string PDO binds for false as false.
     */
    public function cast(string $expression, bool $parameter, string $table, string $column): string
    {
        $relation = $this->relations->get($table);
        $type = $relation === null || isset($relation['viewSql']) ? null : ($relation['columnTypes'][$column] ?? null);
        if (!$type instanceof ColumnDeclaration) {
            return $expression;
        }
        if ($parameter && $type->family === ColumnTypeFamily::BOOLEAN) {
            return "CAST(COALESCE(NULLIF(CAST($expression AS TEXT), ''), 'false') AS BOOLEAN)";
        }

        return $this->castRenderer->renderCast($expression, $type);
    }
}
