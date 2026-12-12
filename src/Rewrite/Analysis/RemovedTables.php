<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Analysis;

use SqlSemantics\Binding\TableReference;
use SqlSemantics\Binding\TableResolutionKind;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Exception\RemovedTableException;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Refuses a statement naming a table the session dropped, as PostgreSQL refuses a relation that does not exist.
 *
 * After `DROP TABLE` the session holds no table of the name, so the statement would otherwise be passed to
 * PostgreSQL, which reads or writes the physical table the session dropped, or be simulated into a table that no
 * longer exists. PostgreSQL says `relation "<name>" does not exist` (SQLSTATE 42P01), naming the relation as the
 * statement wrote it. A schema-qualified name is the session's table of that name, as the rewrite reads it.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class RemovedTables
{
    /**
     * Binds the session state that says which tables were dropped and which are held again.
     */
    public function __construct(
        private TableDefinitionRegistry $registry,
        private ShadowStore $shadowStore,
        private ViewDefinitionSet $views,
    ) {
    }

    /**
     * Refuses the statement at the first table it names that the session dropped and holds no longer.
     *
     * A name a common table expression or a derived table answers to is not a table.
     *
     * @throws RemovedTableException When the statement names a dropped table.
     */
    public function assertNoneNamed(Statement $statement, string $sql): void
    {
        foreach ($statement->tableReferences() as $reference) {
            if ($this->names($reference)) {
                throw $this->refusal($sql, $reference->name->name, $reference->name->schema);
            }
        }
    }

    /**
     * Answers whether a table reference names a table the session dropped and holds no longer.
     */
    public function names(TableReference $reference): bool
    {
        if ($reference->resolution !== TableResolutionKind::Missing && $reference->resolution !== TableResolutionKind::Undeclared) {
            return false;
        }
        $name = $reference->name->name;

        return $this->registry->isRemoved($name)
            && !$this->registry->has($name)
            && !$this->shadowStore->has($name)
            && !$this->views->has($name);
    }

    /**
     * Returns PostgreSQL's refusal of a relation that does not exist.
     */
    public function refusal(string $sql, string $table, ?string $schema = null): RemovedTableException
    {
        $relation = $schema === null ? $table : $schema . '.' . $table;

        return new RemovedTableException($sql, $table, sprintf('relation "%s" does not exist', $relation), '42P01');
    }
}
