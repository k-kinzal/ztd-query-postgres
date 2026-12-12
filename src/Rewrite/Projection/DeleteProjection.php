<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlSemantics\Clause\DeleteClause;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;

/**
 * Projects a `DELETE` into the rows it deletes.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class DeleteProjection
{
    private PgSqlIdentifierQuoter $quoter;

    /**
     * Creates the projection of the rows a DELETE removes.
     */
    public function __construct(private ShadowRelations $relations)
    {
        $this->quoter = new PgSqlIdentifierQuoter();
    }

    /**
     * Returns the select of the deleted rows.
     */
    public function of(DeleteClause $delete, SourceText $source): WriteSelect
    {
        $target = $delete->targets[0];
        $table = $target->name->name;
        $qualifier = $this->quoter->quote($target->alias ?? $table);
        $selects = array_map(
            fn (string $column): string => $qualifier . '.' . $this->quoter->quote($column) . ' AS ' . $this->quoter->quote($column),
            $this->relations->columns($table) ?? [],
        );

        return new WriteSelect('SELECT ' . ($selects === [] ? $qualifier . '.*' : implode(', ', $selects))
            . ' FROM ' . $this->quoter->quote($table)
            . ($target->alias === null ? '' : ' AS ' . $this->quoter->quote($target->alias))
            . ($delete->fromSpan === null ? '' : ', ' . $source->slice($delete->fromSpan))
            . ($delete->whereSpan === null ? '' : ' WHERE ' . $source->slice($delete->whereSpan)));
    }
}
