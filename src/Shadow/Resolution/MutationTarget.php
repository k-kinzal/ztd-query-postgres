<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Resolution;

use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Platform\Postgres\Rewrite\Partition\StorageTable;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\ShadowStore;
use ZtdQuery\Shadow\ShadowTableState;

/**
 * The table a row mutation writes: the one the statement names, whose rows live in the root of its
 * partition tree.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class MutationTarget
{
    /**
     * Creates the lookup of the table a write changes.
     */
    public function __construct(
        private TableDefinitionRegistry $registry,
        private ShadowStore $shadowStore,
    ) {
    }

    /**
     * Returns the table whose shadow rows the mutation changes, after checking that the session knows the
     * named table.
     *
     * @throws UnknownSchemaException
     */
    public function storage(string $tableName, string $sql): string
    {
        if (!$this->registry->has($tableName) && $this->shadowStore->state($tableName) !== ShadowTableState::Initialized) {
            throw new UnknownSchemaException($sql, $tableName, 'table');
        }
        $storage = (new StorageTable($this->registry))->storageTable($tableName);
        $this->shadowStore->ensure($storage);

        return $storage;
    }
}
