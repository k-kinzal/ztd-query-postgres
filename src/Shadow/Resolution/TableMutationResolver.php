<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Resolution;

use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Schema\SchemaEffect;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Table\MultiDropTableMutation;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Partition\PartitionClauses;
use ZtdQuery\Platform\SchemaParser;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\Mutation\ShadowMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableAsSelectMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableLikeMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableMutation;
use ZtdQuery\Shadow\Mutation\Table\DropTableMutation;

/**
 * Resolves the mutations of `CREATE TABLE` (with `LIKE`, `AS SELECT` or `PARTITION OF`) and `DROP TABLE`.
 * `ALTER TABLE` is not supported.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class TableMutationResolver
{
    /**
     * Creates the resolver of the mutations CREATE TABLE, DROP TABLE and ALTER TABLE make.
     */
    public function __construct(
        private TableDefinitionRegistry $registry,
        private SchemaParser $schemaParser,
    ) {
    }

    /**
     * Resolves a `CREATE TABLE`.
     *
     * @throws UnknownSchemaException
     * @throws UnsupportedSqlException
     */
    public function resolveCreateTable(Statement $statement, SchemaEffect $effect, string $sql): ShadowMutation
    {
        $tableName = $effect->target->name;
        if (!$effect->conditional && $this->registry->has($tableName)) {
            throw new UnsupportedSqlException($sql, 'Table already exists');
        }
        $declaration = $effect->declaration;
        $parent = (new PartitionClauses())->parent($statement);
        if ($parent !== null) {
            return $this->resolvePartition($statement, $tableName, $parent->name->name, $effect->conditional, $sql);
        }
        $like = $this->likeSource($statement);
        if ($like !== null) {
            if (!$this->registry->has($like)) {
                throw new UnknownSchemaException($sql, $like, 'table');
            }

            return new CreateTableLikeMutation($tableName, $like, $this->registry, $effect->conditional);
        }
        if ($declaration?->querySpan !== null) {
            return new CreateTableAsSelectMutation(
                $tableName,
                array_map(static fn ($column): string => $column->name, $declaration->columns),
                $this->registry,
                new ColumnDeclaration(ColumnTypeFamily::TEXT, 'TEXT'),
                $effect->conditional,
            );
        }
        $definition = $this->schemaParser->parse($sql);
        if ($definition === null) {
            throw new UnsupportedSqlException($sql, 'Cannot resolve table definition');
        }

        return new CreateTableMutation($tableName, $definition, $this->registry, $sql, $effect->conditional);
    }

    /**
     * Resolves a `DROP TABLE` of one or more tables.
     *
     * @param non-empty-list<SchemaEffect> $effects
     * @throws UnknownSchemaException
     */
    public function resolveDropTable(array $effects, string $sql): ShadowMutation
    {
        $drops = [];
        foreach ($effects as $effect) {
            $tableName = $effect->target->name;
            if (!$effect->conditional && !$this->registry->has($tableName)) {
                throw new UnknownSchemaException($sql, $tableName, 'table');
            }
            $drops[] = new DropTableMutation($tableName, $this->registry, $sql, $effect->conditional);
        }

        return count($drops) === 1 ? $drops[0] : new MultiDropTableMutation($drops);
    }

    /**
     * Refuses `ALTER TABLE` of a known table; an unknown one is reported as unknown.
     *
     * @throws UnknownSchemaException
     * @throws UnsupportedSqlException
     */
    public function resolveAlterTable(SchemaEffect $effect, string $sql): never
    {
        if (!$this->registry->has($effect->target->name)) {
            throw new UnknownSchemaException($sql, $effect->target->name, 'table');
        }

        throw new UnsupportedSqlException($sql, 'ALTER TABLE not yet supported for PostgreSQL');
    }

    /**
     * Returns the table a `CREATE TABLE (LIKE ...)` copies, or null.
     */
    public function likeSource(Statement $statement): ?string
    {
        $like = (new StatementTokens($statement))->nodes('TableLikeClause')[0] ?? null;
        if ($like === null) {
            return null;
        }
        $span = StatementTokens::span($like);
        foreach ($statement->tableReferences() as $reference) {
            if ($span->contains($reference->span)) {
                return $reference->name->name;
            }
        }

        return null;
    }

    /**
     * @throws UnknownSchemaException
     * @throws UnsupportedSqlException
     */
    public function resolvePartition(Statement $statement, string $tableName, string $parentTable, bool $ifNotExists, string $sql): ShadowMutation
    {
        $parentDefinition = $this->registry->get($parentTable);
        if ($parentDefinition === null) {
            throw new UnknownSchemaException($sql, $parentTable, 'table');
        }
        if ($parentDefinition->partitionKey === null) {
            throw new UnsupportedSqlException($sql, 'Partition parent has no partition key metadata');
        }
        $relation = (new PartitionClauses())->relation($statement, $parentTable, $parentDefinition->partitionKey);
        if ($relation === null) {
            throw new UnsupportedSqlException($sql, 'Unsupported partition bound');
        }
        $definition = $parentDefinition->withPartitionRelation($relation);
        $childKey = (new PartitionClauses())->key($statement);
        if ($childKey !== null) {
            $definition = $definition->withPartitionKey($childKey);
        }

        return new CreateTableMutation($tableName, $definition, $this->registry, $sql, $ifNotExists);
    }
}
