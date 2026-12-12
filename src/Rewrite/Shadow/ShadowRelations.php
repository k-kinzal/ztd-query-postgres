<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Shadow;

use ZtdQuery\Rewrite\SqlTransformer;

/**
 * The relations a statement can read from the shadow, looked up by name as PostgreSQL compares names:
 * exactly, once SQL Semantics has folded the unquoted ones.
 *
 * @phpstan-import-type ShadowTable from SqlTransformer
 * @phpstan-import-type ShadowTables from SqlTransformer
 *
 * @visibility public
 * @example Look up a shadowed table by its exact name
 *     $relations = new \ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => []]]);
 *     $relations->columns('users') // => ['id', 'name']
 *     $relations->has('USERS') // => false
 */
final class ShadowRelations
{
    /**
     * @phpstan-param ShadowTables $tables Name => what the shadow holds for it
     */
    public function __construct(public readonly array $tables)
    {
    }

    /**
     * Answers whether the shadow holds a relation of the name.
     */
    public function has(string $name): bool
    {
        return isset($this->tables[$name]);
    }

    /**
     * Returns what the shadow holds for a relation, or null.
     *
     * @phpstan-return ShadowTable|null
     */
    public function get(string $name): ?array
    {
        return $this->tables[$name] ?? null;
    }

    /**
     * Returns the columns of a table in declaration order, or null for a view or an unknown name.
     *
     * @return list<string>|null
     */
    public function columns(string $name): ?array
    {
        $table = $this->get($name);
        if ($table === null || isset($table['viewSql'])) {
            return null;
        }

        return array_values($table['columns']);
    }

    /**
     * Returns the table whose rows hold a relation's rows: the root of a partition tree, or the table itself.
     */
    public function storage(string $name): string
    {
        $table = $this->get($name);

        return $table === null || isset($table['viewSql']) ? $name : ($table['storageTable'] ?? $name);
    }

    /**
     * Returns the columns shadow rows hold, in the order they first appear.
     *
     * @param array<int, array<string, mixed>> $rows
     *
     * @return list<string>
     */
    public static function rowColumns(array $rows): array
    {
        $columns = [];
        foreach ($rows as $row) {
            foreach (array_keys($row) as $column) {
                $columns[$column] = true;
            }
        }

        return array_map('strval', array_keys($columns));
    }
}
