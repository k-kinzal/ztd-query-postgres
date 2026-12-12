<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\Assignment;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;

/**
 * The value each assigned column takes in an `UPDATE`, `ON CONFLICT DO UPDATE` or `MERGE ... UPDATE`.
 *
 * `DEFAULT` takes the column's default. A row assignment from a sub-select, `(a, b) = (SELECT ...)`,
 * assigns each column the field at its position, NULL when the sub-select returns no row. A later
 * assignment of a column wins, as PostgreSQL rejects two anyway. Each value is converted to the type of its
 * column when it is written (see {@see ColumnAssignment}), so a value the column cannot hold fails the write.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class AssignmentSelects
{
    private const ROW = '__ztd_row';

    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the renderer of SET assignments over the statement's source text.
     */
    public function __construct(private ShadowRelations $relations, private StatementTokens $tokens)
    {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the expression of each assigned column, by column name.
     *
     * @param list<Assignment> $assignments
     *
     * @return array<string, string>
     * @throws UnsupportedSqlException
     * @throws InvalidStatementException When a value cannot be assigned to its column.
     */
    public function of(array $assignments, string $table, SourceText $source, string $sql): array
    {
        $shared = [];
        foreach ($assignments as $assignment) {
            $shared[$assignment->valueSpan->start . ':' . $assignment->valueSpan->end][] = $assignment->column;
        }
        $relation = $this->relations->get($table);
        $defaults = $relation === null || isset($relation['viewSql']) ? [] : ($relation['columnDefaults'] ?? []);
        $values = new ColumnAssignment($this->relations, $this->tokens);
        $assigned = [];
        foreach ($assignments as $assignment) {
            if (count($this->tokens->within($assignment->targetSpan)) !== 1) {
                throw new UnsupportedSqlException($sql, 'Assignment to a subscript or field of a column');
            }
            $group = $shared[$assignment->valueSpan->start . ':' . $assignment->valueSpan->end];
            unset($assigned[$assignment->column]);
            $assigned[$assignment->column] = $values->of(match (true) {
                $assignment->isDefault => $defaults[$assignment->column] ?? 'NULL',
                count($group) > 1 => $this->field($source->slice($assignment->valueSpan), $group, $assignment->column),
                default => $source->slice($assignment->valueSpan),
            }, $assignment->isDefault || count($group) > 1 ? null : $assignment->valueSpan, $table, $assignment->column, $sql);
        }

        return $assigned;
    }

    /**
     * Reads one field of the row a sub-select returns.
     *
     * @param list<string> $columns
     */
    public function field(string $subSelect, array $columns, string $column): string
    {
        $row = $this->quoter->quote(self::ROW);
        $names = array_map(fn (int $index): string => $this->quoter->quote(self::ROW . '_' . $index), array_keys($columns));
        $position = array_search($column, $columns, true);

        return '(SELECT ' . $row . '.' . $names[(int) $position] . ' FROM ' . $subSelect . ' AS ' . $row . ' (' . implode(', ', $names) . '))';
    }
}
