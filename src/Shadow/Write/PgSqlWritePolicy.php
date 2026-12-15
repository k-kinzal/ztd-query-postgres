<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Write;

use ZtdQuery\Exception\SimulationException;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Shadow\Write\ProposedRow;
use ZtdQuery\Shadow\Write\RowCounting;
use ZtdQuery\Shadow\Write\RowRequirement;
use ZtdQuery\Shadow\Write\WritePolicy;

/**
 * The rules PostgreSQL decides the rows an INSERT or INSERT ... ON CONFLICT writes by.
 *
 * A row that holds NULL in a NOT NULL column is refused ({@see PgSqlNotNullRequirement}); `ON CONFLICT DO NOTHING`
 * skips only a row that conflicts, never one that breaks a constraint. The rows are counted as
 * {@see PgSqlRowCounting} says PostgreSQL counts them.
 *
 * @visibility ZtdQuery\Platform\Postgres
 *
 * @example A policy that requires nothing counts an inserted row once
 *     (new \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy([], new \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting()))->counting()->inserted(['id' => 1]) // => 1
 */
final class PgSqlWritePolicy implements WritePolicy
{
    /**
     * Composes the rules.
     *
     * @param list<RowRequirement> $requirements Judge a row, in order
     */
    public function __construct(
        private readonly array $requirements,
        private readonly RowCounting $counting,
    ) {
    }

    /**
     * Returns the policy of a write to a table, or null when the table's definition is not known.
     *
     * @example
     *     \ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy::of('t', null, 'SQL') // => null
     */
    public static function of(string $tableName, ?TableDefinition $definition, string $sql): ?self
    {
        if ($definition === null) {
            return null;
        }

        return new self([new PgSqlNotNullRequirement($definition, $tableName, $sql)], new PgSqlRowCounting());
    }

    /**
     * Returns the first refusal a requirement gives the row, or null when it keeps every requirement.
     */
    public function refusal(ProposedRow $row): ?SimulationException
    {
        foreach ($this->requirements as $requirement) {
            $refusal = $requirement->refusal($row);
            if ($refusal !== null) {
                return $refusal;
            }
        }

        return null;
    }

    /**
     * Returns how PostgreSQL counts the rows of the write.
     */
    public function counting(): RowCounting
    {
        return $this->counting;
    }
}
