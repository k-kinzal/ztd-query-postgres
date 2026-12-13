<?php

declare(strict_types=1);

namespace Tests\Fake;

use LogicException;
use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\MergeClause;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\InsertProjection;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\MergeProjection;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Upsert\UpsertExpressions;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;
use ZtdQuery\Schema\Key\IdentityGenerationStrategy;

/**
 * Projections of writes over small shadows, with the clause and the statement they project.
 */
final class Projections
{
    /**
     * Returns the projection of an INSERT into `users (id, name, flag)` with its clause and statement.
     *
     * @throws LogicException When the SQL is not the statement this reads.
     *
     * @return array{InsertProjection, InsertClause, Statement}
     */
    public static function insert(string $sql): array
    {
        $relations = new ShadowRelations(['users' => [
            'rows' => [],
            'columns' => ['id', 'name', 'flag'],
            'columnTypes' => [
                'id' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER'),
                'name' => new ColumnDeclaration(ColumnTypeFamily::TEXT, 'TEXT'),
                'flag' => new ColumnDeclaration(ColumnTypeFamily::BOOLEAN, 'BOOLEAN'),
            ],
            'columnDefaults' => ['name' => "'anon'"],
            'identityStrategies' => ['id' => IdentityGenerationStrategy::Sequence],
        ]]);
        $statement = AnalyzedSql::statement($sql);
        $insert = $statement->writeClauses()[0];
        if (!$insert instanceof InsertClause) {
            throw new LogicException('Not an INSERT: ' . $sql);
        }

        return [new InsertProjection($relations, new ShadowIdentityAllocator(), new StatementTokens($statement)), $insert, $statement];
    }

    /**
     * Returns the projection of a MERGE into `users (id, name)` with its clause and statement.
     *
     * @throws LogicException When the SQL is not the statement this reads.
     *
     * @return array{MergeProjection, MergeClause, Statement}
     */
    public static function merge(string $sql, ?string $grammarVersion = null): array
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => [], 'columnDefaults' => ['name' => "'anon'"]]]);
        $statement = AnalyzedSql::statement($sql, $grammarVersion);
        $merge = $statement->writeClauses()[0];
        if (!$merge instanceof MergeClause) {
            throw new LogicException('Not a MERGE: ' . $sql);
        }

        return [new MergeProjection($relations, new ShadowIdentityAllocator(), new StatementTokens($statement)), $merge, $statement];
    }

    /**
     * Returns the readers of the upsert expressions of `INSERT INTO users AS t ... DO UPDATE SET <set>`.
     *
     * @throws LogicException When the SET clause does not make an upsert.
     * @return array{UpsertExpressions, InsertClause, Statement}
     */
    public static function upsert(string $set): array
    {
        $sql = "INSERT INTO users AS t VALUES (7, 'n') ON CONFLICT (id) DO UPDATE SET $set";
        $statement = AnalyzedSql::onUsers($sql);
        $insert = $statement->writeClauses()[0];
        if (!$insert instanceof InsertClause || $insert->upsert === null) {
            throw new LogicException('Not an upsert: ' . $sql);
        }

        return [new UpsertExpressions($statement, ['users', 't'], $sql), $insert, $statement];
    }

    /**
     * Returns the shadow of `users`, whose columns are of the types an assignment converts differently.
     */
    public static function typed(): ShadowRelations
    {
        return new ShadowRelations(['users' => [
            'rows' => [],
            'columns' => ['id', 'flag', 'code', 'initial', 'born', 'seen', 'scores', 'doc', 'untyped'],
            'columnTypes' => [
                'id' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER'),
                'flag' => new ColumnDeclaration(ColumnTypeFamily::BOOLEAN, 'BOOLEAN'),
                'code' => new ColumnDeclaration(ColumnTypeFamily::STRING, 'VARCHAR(5)'),
                'initial' => new ColumnDeclaration(ColumnTypeFamily::STRING, 'CHAR'),
                'born' => new ColumnDeclaration(ColumnTypeFamily::DATE, 'DATE'),
                'seen' => new ColumnDeclaration(ColumnTypeFamily::TIMESTAMP, 'timestamptz'),
                'scores' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER[]'),
                'doc' => new ColumnDeclaration(ColumnTypeFamily::JSON, 'JSONB'),
            ],
        ]]);
    }
}
