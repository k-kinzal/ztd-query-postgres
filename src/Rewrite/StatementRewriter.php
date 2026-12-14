<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite;

use SqlSemantics\Clause\DeleteClause;
use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\MergeClause;
use SqlSemantics\Clause\UpdateClause;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\StatementKind;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\RemovedTableException;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\CastRenderer;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\RemovedTables;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\SessionCatalog;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\StatementValidator;
use ZtdQuery\Platform\Postgres\Rewrite\Context\TableContext;
use ZtdQuery\Platform\Postgres\Rewrite\Partition\PgSqlPartitionPredicateRenderer;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\WriteSelect;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowCtes;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowEdits;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowedStatement;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\InsertMutationResolver;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\RowMutationResolver;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\TableMutationResolver;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\SchemaParser;
use ZtdQuery\Rewrite\AffectedRowsMode;
use ZtdQuery\Rewrite\QueryKind;
use ZtdQuery\Rewrite\RewritePlan;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Builds the read projection and mutation plan for one PostgreSQL statement.
 *
 * The statement is analyzed once, against the relations the session holds, and every step works from that
 * analysis: its kind, its diagnostics, the tables it reads and the spans of its clauses.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class StatementRewriter
{
    private const EMPTY_RESULT = 'SELECT 1 WHERE FALSE';

    /**
     * Binds the session state and the collaborators of the rewrite.
     */
    public function __construct(
        private PgSqlStatementAnalyzer $analyzer,
        private PgSqlQueryGuard $guard,
        private SchemaParser $schemaParser,
        private TableDefinitionRegistry $registry,
        private ShadowStore $shadowStore,
        private ViewDefinitionSet $views,
        private ShadowIdentityAllocator $identities,
        private CastRenderer $castRenderer,
    ) {
    }

    /**
     * Builds the read projection and mutation plan for one PostgreSQL statement.
     *
     * @throws UnknownSchemaException When the statement names a table the session does not know.
     * @throws UnsupportedSqlException When the statement cannot be simulated.
     * @throws InvalidStatementException When ZTD refuses the statement as invalid against the session's relations.
     * @throws RemovedTableException When the statement reads or writes a table the session dropped.
     */
    public function rewriteStatement(string $stmtSql, string $originalSql): RewritePlan
    {
        $catalog = new SessionCatalog($this->analyzer, $this->registry, $this->shadowStore, $this->views);
        $context = $catalog->context();
        $statement = $this->analyzer->analyze($stmtSql, $context);
        if ($statement === null) {
            throw new UnsupportedSqlException($originalSql, 'Cannot analyze', $this->analyzer->failure($stmtSql, $context));
        }
        $kind = $this->guard->kindOf($statement);
        $validator = new StatementValidator();
        if ($kind === null) {
            if ($catalog->knowsRelations()) {
                $validator->assertNoMissingTable($statement, $originalSql);
            }

            throw UnsupportedSqlException::notSimulated($originalSql);
        }
        if ($kind === QueryKind::SKIPPED) {
            return new RewritePlan($stmtSql, QueryKind::SKIPPED);
        }
        if ($this->guard->runsAsWritten($statement)) {
            return new RewritePlan($stmtSql, QueryKind::READ);
        }
        if ($kind === QueryKind::READ || $kind === QueryKind::WRITE_SIMULATED) {
            (new RemovedTables($this->registry, $this->shadowStore, $this->views))->assertNoneNamed($statement, $originalSql);
        }
        if ($kind === QueryKind::READ) {
            if ($catalog->knowsRelations()) {
                $validator->assertKnownTables($statement, $originalSql);
            }

            return new RewritePlan($this->read($statement), QueryKind::READ);
        }
        if ($kind === QueryKind::DDL_SIMULATED) {
            $validator->assertValid($statement, $originalSql);

            return $this->schemaChange($statement, $stmtSql, $originalSql);
        }
        $validator->assertInsertable($statement, $originalSql, $catalog->knowsRelations());
        if ($catalog->knowsRelations()) {
            $validator->assertValid($statement, $originalSql);
        }

        return $this->write($statement, $stmtSql);
    }

    /**
     * Returns a read statement edited to read the shadow.
     */
    public function read(Statement $statement): string
    {
        [$relations, $shadowed] = $this->shadowed($statement);

        return $shadowed->read(($this->shadowCtes($relations))->for($statement, $shadowed->declaredNames()));
    }

    /**
     * Builds the plan of a simulated INSERT, UPDATE, DELETE, MERGE or TRUNCATE.
     *
     * @throws UnsupportedSqlException
     * @throws InvalidStatementException When PostgreSQL refuses the write, such as a value for a `GENERATED ALWAYS` identity column.
     */
    public function write(Statement $statement, string $sql): RewritePlan
    {
        $tokens = new StatementTokens($statement);
        if ($tokens->statementNode()?->name === 'TruncateStmt') {
            return $this->truncate($statement, $sql);
        }
        $clause = $this->writeClause($statement, $tokens, $sql);
        $target = $clause instanceof UpdateClause || $clause instanceof DeleteClause ? $clause->targets[0] : $clause->target;
        if ($this->views->has($target->name->name) && !$this->registry->has($target->name->name)) {
            throw new UnsupportedSqlException($sql, 'Writing through a view');
        }
        $rows = new RowMutationResolver($this->registry, $this->shadowStore);
        [$relations, $shadowed, $source] = $this->shadowed($statement);
        $identity = Projection\IdentityColumns::of($this->registry->get($target->name->name));
        [$mutation, $select] = match (true) {
            $clause instanceof InsertClause => [
                (new InsertMutationResolver($this->registry))->resolveInsert($statement, $clause, $sql),
                $this->insert($statement, $clause, $relations, $source, $sql, $identity),
            ],
            $clause instanceof UpdateClause => [
                $rows->resolveUpdate($target, $sql),
                (new Projection\UpdateProjection($relations, $tokens))->of($clause, $source, $sql),
            ],
            $clause instanceof DeleteClause => [
                $rows->resolveDelete($target, $sql),
                (new Projection\DeleteProjection($relations))->of($clause, $source),
            ],
            $clause instanceof MergeClause => [
                $rows->resolveMerge($target, $sql),
                $this->merge($clause, $relations, $source, $tokens, $sql, $identity),
            ],
        };
        $identity->assertWritable($clause, $relations->columns($target->name->name) ?? [], $tokens, $sql);
        $ctes = ($this->shadowCtes($relations))->for($statement, $shadowed->declaredNames());

        return new RewritePlan(
            $shadowed->select($ctes, $select->ctes, $select->select),
            QueryKind::WRITE_SIMULATED,
            $mutation,
            (new Projection\ReturningItems($statement))->of($clause->returningShape, $sql),
            $clause instanceof MergeClause ? AffectedRowsMode::Changed : AffectedRowsMode::Matched,
        );
    }

    /**
     * Returns the renderer of the CTEs that shadow the session's relations, reading view queries against them.
     */
    public function shadowCtes(ShadowRelations $relations): ShadowCtes
    {
        $context = (new SessionCatalog($this->analyzer, $this->registry, $this->shadowStore, $this->views))->context();

        return new ShadowCtes($relations, $this->analyzer, $context, $this->castRenderer);
    }

    /**
     * Returns the one clause a simulated write holds, refusing a data-modifying `WITH` and `WHERE CURRENT OF`.
     *
     * @throws UnsupportedSqlException When the statement is not one write ZTD can simulate.
     */
    public function writeClause(Statement $statement, StatementTokens $tokens, string $sql): InsertClause|UpdateClause|DeleteClause|MergeClause
    {
        $clauses = $statement->writeClauses();
        if (count($clauses) !== 1) {
            throw new UnsupportedSqlException($sql, 'Data-modifying statement in WITH');
        }
        foreach ($tokens->nodes('where_or_current_clause') as $where) {
            foreach ($where->tokens() as $token) {
                if ($token->name === 'CURRENT_P') {
                    throw new UnsupportedSqlException($sql, 'WHERE CURRENT OF');
                }
            }
        }
        $clause = $clauses[0];
        if (!$clause instanceof InsertClause && !$clause instanceof UpdateClause && !$clause instanceof DeleteClause && !$clause instanceof MergeClause) {
            throw new UnsupportedSqlException($sql, 'Statement type not supported by transformer');
        }

        return $clause;
    }

    /**
     * Builds the SELECT of an INSERT, wrapped with the DO UPDATE side of an upsert.
     *
     * @param Projection\IdentityColumns|null $identity The identity columns of the target, whose values `OVERRIDING USER VALUE` drops
     * @throws UnsupportedSqlException
     */
    public function insert(Statement $statement, InsertClause $insert, ShadowRelations $relations, SourceText $source, string $sql, ?Projection\IdentityColumns $identity = null): WriteSelect
    {
        $this->identities->beginProjection();
        $tokens = new StatementTokens($statement);
        $overridden = $identity?->overridden(Projection\IdentityColumns::overriding($tokens, $insert->span)) ?? [];
        $select = (new Projection\InsertProjection($relations, $this->identities, $tokens))->of($insert, $source, $sql, $overridden);
        $upsert = $insert->upsert;
        if ($upsert === null) {
            return $select;
        }
        $table = $insert->target->name->name;
        [$candidateKeys, $predicate] = (new InsertMutationResolver($this->registry))->conflictKeys($statement, $insert, $sql);
        $keys = array_values(array_map('array_values', $candidateKeys?->keys() ?? []));
        if ($keys === [] && $upsert->conflictColumns !== []) {
            $keys = [$upsert->conflictColumns];
        }
        $relation = $relations->get($table);

        return (new Projection\UpsertProjection($statement, $source, new Projection\ColumnAssignment($relations, new StatementTokens($statement)), $sql))->of(
            $select,
            $upsert,
            $table,
            $insert->target->alias,
            $relations->columns($table) ?? [],
            $keys,
            $relation === null || isset($relation['viewSql']) ? [] : ($relation['columnDefaults'] ?? []),
            $predicate,
            $insert->scopeId(),
        );
    }

    /**
     * Builds the plan of a simulated CREATE TABLE, DROP TABLE or ALTER TABLE.
     *
     * @throws UnsupportedSqlException
     * @throws UnknownSchemaException
     */
    public function schemaChange(Statement $statement, string $stmtSql, string $originalSql): RewritePlan
    {
        $tables = new TableMutationResolver($this->registry, $this->schemaParser);
        $effects = $statement->schemaEffects();
        if ($effects === []) {
            throw new UnsupportedSqlException($originalSql, 'Cannot resolve table definition');
        }
        if ($statement->kind() === StatementKind::DropTable) {
            return new RewritePlan(self::EMPTY_RESULT, QueryKind::DDL_SIMULATED, $tables->resolveDropTable($effects, $stmtSql));
        }
        if ($statement->kind() === StatementKind::AlterTable) {
            $tables->resolveAlterTable($effects[0], $stmtSql);
        }
        $mutation = $tables->resolveCreateTable($statement, $effects[0], $stmtSql);
        $query = $effects[0]->declaration?->querySpan;
        if ($query === null) {
            return new RewritePlan(self::EMPTY_RESULT, QueryKind::DDL_SIMULATED, $mutation);
        }
        $catalog = new SessionCatalog($this->analyzer, $this->registry, $this->shadowStore, $this->views);
        $select = $this->analyzer->analyze($query->slice($statement->toString()), $catalog->context());
        if ($select === null) {
            throw new UnsupportedSqlException($originalSql, 'Cannot analyze the query of CREATE TABLE AS');
        }

        return new RewritePlan($this->read($select), QueryKind::DDL_SIMULATED, $mutation);
    }

    /**
     * Returns the shadowed relations, and the statement with its source edited to read them.
     *
     * @return array{ShadowRelations, ShadowedStatement, SourceText}
     */
    public function shadowed(Statement $statement): array
    {
        $context = new TableContext(new PgSqlPartitionPredicateRenderer(), $this->registry, $this->shadowStore, $this->views);
        $relations = new ShadowRelations($context->buildTableContext($this->shadowStore->getAll()));
        $source = SourceText::of($statement);
        $source = $source->withEdits((new ShadowEdits($relations))->of($statement));

        return [$relations, new ShadowedStatement($statement, $source), $source];
    }

    /**
     * Builds the SELECT that returns the rows a MERGE leaves in its target.
     *
     * @param Projection\IdentityColumns|null $identity The identity columns of the target, whose values `OVERRIDING USER VALUE` drops
     * @throws UnsupportedSqlException When an action cannot be simulated.
     */
    public function merge(MergeClause $merge, ShadowRelations $relations, SourceText $source, StatementTokens $tokens, string $sql, ?Projection\IdentityColumns $identity = null): WriteSelect
    {
        $this->identities->beginProjection();

        return (new Projection\MergeProjection($relations, $this->identities, $tokens, $identity ?? new Projection\IdentityColumns([])))->of($merge, $source, $sql);
    }

    /**
     * @throws UnsupportedSqlException
     */
    public function truncate(Statement $statement, string $sql): RewritePlan
    {
        $targets = $statement->externalTableReferences();
        if ($targets === []) {
            throw new UnsupportedSqlException($sql, 'Cannot resolve TRUNCATE target');
        }

        return new RewritePlan(
            self::EMPTY_RESULT,
            QueryKind::WRITE_SIMULATED,
            (new RowMutationResolver($this->registry, $this->shadowStore))->resolveTruncate($targets),
        );
    }
}
