<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Shadow;

use SqlSemantics\Binding\ColumnReference;
use SqlSemantics\Binding\TableReference;
use SqlSemantics\Binding\TableResolutionKind;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

/**
 * The edits that make a statement read shadowed tables from their CTEs.
 *
 * A CTE has no schema, so a schema-qualified name of a shadowed table (`public.items`, `public.items.id`)
 * loses its schema. The analysis resolved the name against the search path first, so a table of another
 * schema is never taken for the shadowed one.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class ShadowEdits
{
    /**
     * Creates the collector of the span edits that point table references at their shadows.
     */
    public function __construct(private ShadowRelations $relations)
    {
    }

    /**
     * Returns the edits of a statement, by span.
     *
     * @return list<array{Span, string}>
     */
    public function of(Statement $statement): array
    {
        $tokens = new StatementTokens($statement);
        $samples = (new TableSamples($this->relations))->edits($statement, $this->shadowedReferences($statement), $tokens);
        $edits = [];
        foreach ($this->shadowedReferences($statement) as $reference) {
            $edit = $this->unqualifiedTable($reference, $tokens);
            if ($edit !== null) {
                $edits[] = $edit;
            }
        }
        foreach ($statement->columnReferences() as $column) {
            $edit = $this->unqualifiedColumn($column, $tokens);
            if ($edit !== null) {
                $edits[] = $edit;
            }
        }

        $outside = array_filter($edits, static function (array $edit) use ($samples): bool {
            foreach ($samples as [$sampled]) {
                if ($sampled->contains($edit[0])) {
                    return false;
                }
            }

            return true;
        });

        return [...array_values($outside), ...$samples];
    }

    /**
     * Returns the references to tables and views the shadow holds, in text order.
     *
     * @return list<TableReference>
     */
    public function shadowedReferences(Statement $statement): array
    {
        return array_values(array_filter(
            $statement->externalTableReferences(),
            fn (TableReference $reference): bool => in_array($reference->resolution, [TableResolutionKind::Declared, TableResolutionKind::Undeclared], true)
                && $this->relations->has($reference->name->name),
        ));
    }

    /**
     * Drops the schema of a schema-qualified reference to a shadowed table.
     *
     * @return array{Span, string}|null
     */
    public function unqualifiedTable(TableReference $reference, StatementTokens $tokens): ?array
    {
        if ($reference->name->schema === null) {
            return null;
        }
        $within = $tokens->within($reference->span);
        foreach ($within as $index => $token) {
            if ($token->name === '.' && isset($within[$index - 1], $within[$index + 1])) {
                return [new Span($within[$index - 1]->offset, $within[$index + 1]->offset), ''];
            }
        }

        return null;
    }

    /**
     * Drops the schema of a column named with its schema and shadowed table (`public.items.id`).
     *
     * @return array{Span, string}|null
     */
    public function unqualifiedColumn(ColumnReference $column, StatementTokens $tokens): ?array
    {
        if ($column->qualifier === null) {
            return null;
        }
        $within = $tokens->within($column->span);
        if (count($within) !== 5 || $within[1]->name !== '.' || $within[3]->name !== '.') {
            return null;
        }
        $table = $column->table?->name->name;
        if ($table === null || !$this->relations->has($table)) {
            return null;
        }

        return [new Span($within[0]->offset, $within[2]->offset), ''];
    }
}
