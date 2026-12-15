<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Write;

use ZtdQuery\Shadow\Write\RowCounting;

/**
 * How PostgreSQL counts the rows an INSERT or INSERT ... ON CONFLICT affects: each row it inserts, and each row
 * `ON CONFLICT DO UPDATE` updates, once, whether the update changes the row or not.
 *
 * A row `ON CONFLICT DO NOTHING` skips, or `DO UPDATE ... WHERE` does not update, is not written and not counted.
 * PostgreSQL has no REPLACE, so it has no {@see \ZtdQuery\Shadow\Write\ReplaceCounting}.
 *
 * @visibility ZtdQuery\Platform\Postgres
 *
 * @example An update that leaves the row as it was is still counted
 *     (new \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting())->updated(['id' => 1], ['id' => 1]) // => 1
 */
final class PgSqlRowCounting implements RowCounting
{
    /**
     * Returns 1: PostgreSQL counts each row it inserts once.
     *
     * @example
     *     (new \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting())->inserted(['id' => 1]) // => 1
     */
    public function inserted(array $row): int
    {
        return 1;
    }


    /**
     * Returns 1: PostgreSQL counts each row `ON CONFLICT DO UPDATE` updates once.
     *
     * @example
     *     (new \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting())->updated(['id' => 1, 'v' => 'a'], ['id' => 1, 'v' => 'b']) // => 1
     */
    public function updated(array $before, array $after): int
    {
        return 1;
    }
}
