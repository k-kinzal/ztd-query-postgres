<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

/**
 * The select that returns the rows a write produces, with the CTEs it adds.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class WriteSelect
{
    /**
     * @param list<string> $ctes CTE definitions the select reads, after the shadow and statement CTEs
     */
    public function __construct(
        public readonly string $select,
        public readonly array $ctes = [],
    ) {
    }
}
