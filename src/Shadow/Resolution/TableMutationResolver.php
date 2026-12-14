<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Resolution;

use Closure;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Schema\SchemaEffect;
use ZtdQuery\Exception\Database\DatabaseError;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\TableAlreadyExistsException;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Table\MultiDropTableMutation;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Partition\PartitionClauses;
use ZtdQuery\Platform\SchemaParser;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;
use ZtdQuery\Schema\TableDefinition;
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
     * @throws InvalidStatementException When two CHECK constraints share a name
     * @throws TableAlreadyExistsException When the table exists and the statement does not say IF NOT EXISTS
     * @throws UnknownSchemaException
     * @throws UnsupportedSqlException
     */
    public function resolveCreateTable(Statement $statement, SchemaEffect $effect, string $sql): ShadowMutation
    {
        $tableName = $effect->target->name;
        if (!$effect->conditional && $this->registry->has($tableName)) {
            throw new TableAlreadyExistsException($sql, $tableName);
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

            return new CreateTableLikeMutation($tableName, $like, $this->registry, $effect->conditional, $this->likeCopy($statement));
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
        $names = array_map(static fn ($check): string => $check->name ?? '', $definition->checkConstraints);
        $repeated = array_values(array_diff_key($names, array_unique($names)));
        if ($repeated !== []) {
            $refusal = sprintf('check constraint "%s" already exists', $repeated[0]);

            throw new InvalidStatementException($sql, 'duplicate_check_constraint', $refusal, new DatabaseError('42710', null, $refusal));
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
     * Returns what CREATE TABLE ... LIKE copies of its source: the CHECK constraints only when it says so, and that an
     * identity column is `GENERATED ALWAYS` only when it copies identity columns.
     *
     * @return Closure(TableDefinition): TableDefinition
     */
    public function likeCopy(Statement $statement): Closure
    {
        $copiesChecks = $this->copiesConstraints($statement);
        $copiesIdentity = $this->copiesIdentity($statement);

        return static function (TableDefinition $source) use ($copiesChecks, $copiesIdentity): TableDefinition {
            $copy = $copiesChecks ? $source : $source->withCheckConstraints([]);

            return $copiesIdentity ? $copy : $copy->withIdentityGenerations([]);
        };
    }

    /**
     * Answers whether CREATE TABLE ... LIKE copies the CHECK constraints: only when the last option naming them, or
     * ALL, says INCLUDING.
     */
    public function copiesConstraints(Statement $statement): bool
    {
        return $this->copies($statement, 'CONSTRAINTS');
    }

    /**
     * Answers whether CREATE TABLE ... LIKE copies identity columns as identity columns: only when the last option
     * naming them, or ALL, says INCLUDING. Without it PostgreSQL copies the column, but not that it is numbered
     * `GENERATED ALWAYS`, so a value written into it is not refused.
     */
    public function copiesIdentity(Statement $statement): bool
    {
        return $this->copies($statement, 'IDENTITY_P');
    }

    /**
     * Answers whether the last option of CREATE TABLE ... LIKE naming what it copies, or ALL, says INCLUDING.
     *
     * @param string $option The token of the option, such as `CONSTRAINTS` or `IDENTITY_P`
     */
    public function copies(Statement $statement, string $option): bool
    {
        $like = (new StatementTokens($statement))->nodes('TableLikeClause')[0] ?? null;
        $copies = false;
        $direction = null;
        foreach ($like === null ? [] : $like->tokens() as $token) {
            if ($token->name === 'INCLUDING' || $token->name === 'EXCLUDING') {
                $direction = $token->name;
            } elseif ($direction !== null && ($token->name === 'ALL' || $token->name === $option)) {
                $copies = $direction === 'INCLUDING';
            }
        }

        return $copies;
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
     * Resolves a `CREATE TABLE ... PARTITION OF`: the partition has the columns and keys of its parent.
     *
     * PostgreSQL 17 refuses a value written into a partition's `GENERATED ALWAYS` identity column as it does for its
     * parent, PostgreSQL 16 does not, so the partition does not refuse it, and ZTD refuses nothing either server accepts.
     *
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
        $definition = $parentDefinition->withPartitionRelation($relation)->withIdentityGenerations([]);
        $childKey = (new PartitionClauses())->key($statement);
        if ($childKey !== null) {
            $definition = $definition->withPartitionKey($childKey);
        }

        return new CreateTableMutation($tableName, $definition, $this->registry, $sql, $ifNotExists);
    }
}
