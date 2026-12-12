<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Mutation\Table;

use ZtdQuery\Shadow\Mutation\ShadowMutation;
use ZtdQuery\Shadow\Mutation\Table\DropTableMutation;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Drops every table a `DROP TABLE a, b, ...` names, in order.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class MultiDropTableMutation implements ShadowMutation
{
    /**
     * @param non-empty-list<DropTableMutation> $drops
     */
    public function __construct(private array $drops)
    {
    }

    /**
     * Applies each drop.
     *
     * @param array<int, array<string, mixed>> $rows
     */
    public function apply(ShadowStore $store, array $rows): void
    {
        foreach ($this->drops as $drop) {
            $drop->apply($store, $rows);
        }
    }

    /**
     * Returns the first table dropped.
     */
    public function tableName(): string
    {
        return $this->drops[0]->tableName();
    }
}
