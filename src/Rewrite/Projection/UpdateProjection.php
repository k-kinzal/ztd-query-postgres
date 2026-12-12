<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\UpdateClause;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Shadow\Mutation\MutationRowIdentity;

/**
 * Projects an `UPDATE` into the rows it writes: every column with its new value, and the primary key the
 * row had before, so that the mutation finds the row to replace.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class UpdateProjection
{
    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the projection of the rows an UPDATE changes.
     */
    public function __construct(private ShadowRelations $relations, private StatementTokens $tokens)
    {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the select of the updated rows.
     */
    public function of(UpdateClause $update, SourceText $source, string $sql): WriteSelect
    {
        $target = $update->targets[0];
        $table = $target->name->name;
        $columns = $this->relations->columns($table) ?? [];
        $qualifier = $this->quoter->quote($target->alias ?? $table);
        $assigned = (new AssignmentSelects($this->relations, $this->tokens))->of($update->assignments, $table, $source, $sql);
        $selects = [];
        foreach ($assigned as $column => $expression) {
            $selects[] = $expression . ' AS ' . $this->quoter->quote($column);
        }
        foreach ($columns as $column) {
            if (!array_key_exists($column, $assigned)) {
                $selects[] = $qualifier . '.' . $this->quoter->quote($column);
            }
        }
        $identity = new MutationRowIdentity();
        foreach ($this->primaryKeys($table) as $primaryKey) {
            $selects[] = $qualifier . '.' . $this->quoter->quote($primaryKey) . ' AS ' . $this->quoter->quote($identity->column($primaryKey));
        }
        if ($selects === []) {
            $selects[] = '*';
        }

        return new WriteSelect('SELECT ' . implode(', ', $selects) . ' FROM ' . $this->quoter->quote($table)
            . ($target->alias === null ? '' : ' AS ' . $this->quoter->quote($target->alias))
            . ($update->fromSpan === null ? '' : ', ' . $source->slice($update->fromSpan))
            . ($update->whereSpan === null ? '' : ' WHERE ' . $source->slice($update->whereSpan)));
    }

    /**
     * @return list<string>
     */
    public function primaryKeys(string $table): array
    {
        $relation = $this->relations->get($table);

        return $relation === null || isset($relation['viewSql']) ? [] : array_values($relation['primaryKeys'] ?? []);
    }
}
