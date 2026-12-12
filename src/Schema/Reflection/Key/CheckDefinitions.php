<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema\Reflection\Key;

use ZtdQuery\Connection\StatementInterface;

/**
 * Turns the CHECK constraints PostgreSQL reports for a table into the constraint clauses of a CREATE TABLE.
 *
 * Each clause names its constraint, so the table keeps the name PostgreSQL gave it.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class CheckDefinitions
{
    /**
     * Returns a `CONSTRAINT "<name>" CHECK (...)` clause for each row of a constraint query.
     *
     * @return list<string>
     */
    public function definitions(StatementInterface|false $statement): array
    {
        $clauses = [];
        foreach ($statement === false ? [] : $statement->fetchAll() as $row) {
            $name = $row['constraint_name'] ?? null;
            $definition = $row['definition'] ?? null;
            if (is_string($name) && is_string($definition) && str_starts_with($definition, 'CHECK')) {
                $clauses[] = 'CONSTRAINT "' . str_replace('"', '""', $name) . '" ' . $definition;
            }
        }

        return $clauses;
    }
}
