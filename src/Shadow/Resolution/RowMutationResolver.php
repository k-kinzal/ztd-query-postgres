<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Resolution;

use SqlSemantics\Binding\TableReference;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\Mutation\Row\DeleteMutation;
use ZtdQuery\Shadow\Mutation\Row\UpdateMutation;
use ZtdQuery\Shadow\Mutation\ShadowMutation;
use ZtdQuery\Shadow\Mutation\Table\MultiTruncateMutation;
use ZtdQuery\Shadow\Mutation\Table\SynchronizeMutation;
use ZtdQuery\Shadow\Mutation\Table\TruncateMutation;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Resolves the mutations of `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE`.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class RowMutationResolver
{
    /**
     * Creates the resolver of the mutations UPDATE, DELETE, MERGE and TRUNCATE make.
     */
    public function __construct(
        private TableDefinitionRegistry $registry,
        private ShadowStore $shadowStore,
    ) {
    }

    /**
     * Resolves an `UPDATE` of a table, checking every row against the constraints the table declares as it is
     * written, as PostgreSQL checks a constraint that is not deferrable.
     */
    public function resolveUpdate(TableReference $target, string $sql): ShadowMutation
    {
        $storage = (new MutationTarget($this->registry, $this->shadowStore))->storage($target->name->name, $sql);
        $definition = $this->registry->get($target->name->name);

        return new UpdateMutation($storage, $definition->primaryKeys ?? [], $definition, $sql, true);
    }

    /**
     * Resolves a `DELETE` from a table.
     */
    public function resolveDelete(TableReference $target, string $sql): ShadowMutation
    {
        $storage = (new MutationTarget($this->registry, $this->shadowStore))->storage($target->name->name, $sql);

        return new DeleteMutation($storage, $this->registry->get($target->name->name)->primaryKeys ?? []);
    }

    /**
     * Resolves a `MERGE`, whose result replaces the target's rows.
     */
    public function resolveMerge(TableReference $target, string $sql): ShadowMutation
    {
        $storage = (new MutationTarget($this->registry, $this->shadowStore))->storage($target->name->name, $sql);

        return new SynchronizeMutation($storage, $this->registry->get($target->name->name), $sql);
    }

    /**
     * Resolves a `TRUNCATE` of one or more tables.
     *
     * @param list<TableReference> $targets
     */
    public function resolveTruncate(array $targets): ShadowMutation
    {
        $names = array_map(static fn (TableReference $target): string => $target->name->name, $targets);

        return count($names) === 1 ? new TruncateMutation($names[0]) : new MultiTruncateMutation($names);
    }
}
