<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Resolution;

use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\UpsertAction;
use SqlSemantics\Clause\UpsertClause;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Partition\StorageTable;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Upsert\UpsertExpressions;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy;
use ZtdQuery\Platform\Postgres\Sql\Conflict\PgSqlConflictTarget;
use ZtdQuery\Schema\Key\CandidateKeySet;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\Mutation\Row\InsertMutation;
use ZtdQuery\Shadow\Mutation\ShadowMutation;
use ZtdQuery\Shadow\Mutation\UpsertExpression;
use ZtdQuery\Shadow\Mutation\UpsertMutation;

/**
 * Resolves the mutation of an `INSERT`, with or without `ON CONFLICT`.
 *
 * The conflict target picks the candidate keys a conflict is looked for on: the key with exactly the
 * listed columns, a partial unique index with them (whose predicate then limits the rows that conflict),
 * or the named constraint. Without a target, every candidate key counts. Every row is checked against every
 * constraint the table declares, and a `DO UPDATE` may not touch a row the statement already inserted or updated.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class InsertMutationResolver
{
    /**
     * Creates the resolver of the mutations INSERT statements make.
     */
    public function __construct(private TableDefinitionRegistry $registry)
    {
    }

    /**
     * Resolves the mutation of an `INSERT`.
     *
     * @throws UnsupportedSqlException
     */
    public function resolveInsert(Statement $statement, InsertClause $insert, string $sql): ShadowMutation
    {
        $tableName = $insert->target->name->name;
        $definition = $this->registry->get($tableName);
        $primaryKeys = $definition !== null ? $definition->primaryKeys : [];
        $storage = (new StorageTable($this->registry))->storageTable($tableName);
        $upsert = $insert->upsert;
        if ($upsert === null) {
            return new InsertMutation($storage, $primaryKeys, false, $definition, $sql, true, $definition?->candidateKeys(), policy: PgSqlWritePolicy::of($storage, $definition, $sql));
        }
        [$candidateKeys, $predicateSpan] = $this->conflictKeys($statement, $insert, $sql);
        $expressions = new UpsertExpressions($statement, [$tableName, $insert->target->alias ?? $tableName], $sql);
        $conflictPredicate = null;
        if ($predicateSpan !== null) {
            $conflictPredicate = $expressions->at($predicateSpan) ?? throw new UnsupportedSqlException($sql, 'Unsupported UPSERT expression');
        }
        if ($upsert->action === UpsertAction::DoNothing || $upsert->assignments === []) {
            return new InsertMutation($storage, $primaryKeys, true, $definition, $sql, true, $candidateKeys, $conflictPredicate, policy: PgSqlWritePolicy::of($storage, $definition, $sql));
        }
        $databaseEvaluated = $candidateKeys !== null && $candidateKeys->keys() !== [];
        [$columns, $values, $sqlValues] = $this->assignments($upsert, $expressions, $databaseEvaluated, $sql);
        $predicate = $upsert->whereSpan === null ? null : $expressions->at($upsert->whereSpan);
        if ($upsert->whereSpan !== null && $predicate === null && !$databaseEvaluated) {
            throw new UnsupportedSqlException($sql, 'Unsupported UPSERT expression');
        }

        return new UpsertMutation(
            $storage,
            $primaryKeys,
            $columns,
            $values,
            $candidateKeys,
            $predicate,
            databaseEvaluated: $databaseEvaluated,
            updateSqlValues: $sqlValues,
            updateSqlPredicate: $upsert->whereSpan?->slice($sql),
            conflictPredicate: $conflictPredicate,
            tableDefinition: $definition,
            sql: $sql,
            touchesEachRowOnce: true,
            policy: PgSqlWritePolicy::of($storage, $definition, $sql),
        );
    }

    /**
     * Reads the DO UPDATE assignments: the columns, the values ZTD evaluates and the SQL of every value.
     * A value ZTD cannot evaluate is refused unless the database evaluates the upsert.
     *
     * @throws UnsupportedSqlException When ZTD would have to evaluate a value it cannot read.
     * @return array{list<string>, array<string, UpsertExpression>, array<string, string>}
     */
    public function assignments(UpsertClause $upsert, UpsertExpressions $expressions, bool $databaseEvaluated, string $sql): array
    {
        $columns = [];
        $values = [];
        $sqlValues = [];
        foreach ($upsert->assignments as $assignment) {
            $columns[] = $assignment->column;
            $sqlValues[$assignment->column] = $assignment->valueSpan->slice($sql);
            $value = $assignment->isDefault ? null : $expressions->at($assignment->valueSpan);
            if ($value === null && !$databaseEvaluated) {
                throw new UnsupportedSqlException($sql, 'Unsupported UPSERT expression');
            }
            if ($value !== null) {
                $values[$assignment->column] = $value;
            }
        }

        return [$columns, $values, $sqlValues];
    }

    /**
     * Returns the candidate keys a conflict is looked for on, and the span of the partial index
     * predicate that limits the conflicting rows, if any.
     *
     * @return array{?CandidateKeySet, ?\SqlSemantics\Span}
     */
    public function conflictKeys(Statement $statement, InsertClause $insert, string $sql): array
    {
        $definition = $this->registry->get($insert->target->name->name);
        $upsert = $insert->upsert;
        if ($definition === null || $upsert === null) {
            return [$definition?->candidateKeys(), null];
        }
        $target = new PgSqlConflictTarget(
            $upsert->conflictColumns !== [] || $upsert->conflictConstraint !== null,
            $upsert->conflictColumns,
            $upsert->conflictWhereSpan?->slice($statement->toString()),
            $upsert->conflictConstraint,
        );
        $resolved = $target->resolve($definition->candidateKeys(), $definition->partialUniqueIndexes, $sql);

        return [$resolved['keys'], $resolved['predicate'] === null ? null : $upsert->conflictWhereSpan];
    }
}
