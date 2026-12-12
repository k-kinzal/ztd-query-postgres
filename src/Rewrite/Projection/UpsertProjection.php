<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\UpsertAction;
use SqlSemantics\Clause\UpsertClause;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Shadow\Mutation\UpsertMutationRow;

/**
 * Adds what `ON CONFLICT DO UPDATE` writes to the inserted rows.
 *
 * Each incoming row carries the value of every assignment and of the `WHERE` condition, evaluated by the
 * database against the existing row it conflicts with, NULL when there is none. The mutation then replaces
 * the existing row with those values, converted to the types of their columns (see {@see ColumnAssignment}).
 * Column names resolve as the analysis bound them: `EXCLUDED.c` reads
 * the incoming row, and the target's name, alias or no qualifier reads the existing row.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class UpsertProjection
{
    private const INCOMING = '__ztd_incoming';

    private const EXISTING = '__ztd_existing';

    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the projection of the DO UPDATE side of an INSERT ... ON CONFLICT.
     */
    public function __construct(private Statement $statement, private SourceText $source, private ColumnAssignment $values, private string $sql)
    {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the select of the incoming rows with the upsert values added; rows of `DO NOTHING` are
     * returned as they are.
     *
     * @param list<string> $tableColumns
     * @param list<list<string>> $candidateKeys
     * @param array<string, string> $defaults Column => default expression
     * @throws InvalidStatementException When a value cannot be assigned to its column.
     */
    public function of(WriteSelect $incoming, UpsertClause $upsert, string $table, ?string $alias, array $tableColumns, array $candidateKeys, array $defaults, ?Span $conflictPredicate, ?int $scopeId): WriteSelect
    {
        if ($upsert->action !== UpsertAction::DoUpdate || $upsert->assignments === [] || $candidateKeys === []) {
            return $incoming;
        }
        $incomingAlias = $this->quoter->quote(self::INCOMING);
        $existingAlias = $this->quoter->quote(self::EXISTING);
        $target = [$table, $alias ?? $table];
        $conflict = $this->conflict($candidateKeys, $existingAlias, $incomingAlias);
        if ($conflictPredicate !== null) {
            $conflict = '(' . $conflict
                . ' AND ' . $this->bound($conflictPredicate, $target, $scopeId, self::EXISTING)
                . ' AND ' . $this->bound($conflictPredicate, $target, $scopeId, self::INCOMING) . ')';
        }
        $selects = array_map(
            fn (string $column): string => $incomingAlias . '.' . $this->quoter->quote($column) . ' AS ' . $this->quoter->quote($column),
            $tableColumns,
        );
        $existing = 'FROM ' . $this->quoter->quote($table) . ' AS ' . $existingAlias . ' WHERE ' . $conflict . ' LIMIT 1';
        $codec = new UpsertMutationRow();
        foreach ($upsert->assignments as $index => $assignment) {
            $value = $this->values->of(
                $assignment->isDefault ? ($defaults[$assignment->column] ?? 'NULL') : $this->bound($assignment->valueSpan, $target, $scopeId, self::EXISTING),
                $assignment->isDefault ? null : $assignment->valueSpan,
                $table,
                $assignment->column,
                $this->sql,
            );
            $selects[] = '(SELECT ' . $value . ' ' . $existing . ') AS ' . $this->quoter->quote($codec->valueColumn($index));
        }
        if ($upsert->whereSpan !== null) {
            $selects[] = '(SELECT ' . $this->bound($upsert->whereSpan, $target, $scopeId, self::EXISTING) . ' ' . $existing . ') AS ' . $this->quoter->quote($codec->predicateColumn());
        }

        return new WriteSelect('SELECT ' . implode(', ', $selects) . ' FROM (' . $incoming->select . ') AS ' . $incomingAlias, $incoming->ctes);
    }

    /**
     * Renders an expression of the upsert with its column names bound to the incoming or existing row.
     *
     * @param array{string, string} $target The target's name and the name it is referred to by
     * @param string $unqualified The row an unqualified name reads
     */
    public function bound(Span $span, array $target, ?int $scopeId, string $unqualified): string
    {
        $edits = [];
        foreach ($this->statement->columnReferencesIn($span) as $column) {
            if ($column->scopeId !== $scopeId) {
                continue;
            }
            $row = match (true) {
                $column->qualifier === null => $unqualified,
                $column->qualifier === $target[0], $column->qualifier === $target[1] => self::EXISTING,
                $column->qualifier === 'excluded' => self::INCOMING,
                default => null,
            };
            if ($row !== null) {
                $edits[] = [$column->span, $this->quoter->quote($row) . '.' . $this->quoter->quote($column->name)];
            }
        }

        return '(' . $this->source->withEdits($edits)->slice($span) . ')';
    }

    /**
     * Renders the condition that an existing row conflicts with an incoming one on any candidate key.
     *
     * @param list<list<string>> $candidateKeys
     */
    public function conflict(array $candidateKeys, string $existingAlias, string $incomingAlias): string
    {
        $keys = [];
        foreach ($candidateKeys as $columns) {
            if ($columns === []) {
                continue;
            }
            $keys[] = '(' . implode(' AND ', array_map(
                fn (string $column): string => $existingAlias . '.' . $this->quoter->quote($column) . ' = ' . $incomingAlias . '.' . $this->quoter->quote($column),
                $columns,
            )) . ')';
        }

        return $keys === [] ? 'FALSE' : '(' . implode(' OR ', $keys) . ')';
    }
}
