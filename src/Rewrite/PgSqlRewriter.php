<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite;

use ZtdQuery\Exception\Constraint\CheckViolationException;
use ZtdQuery\Exception\Database\DatabaseError;
use ZtdQuery\Exception\Database\ErrorDialect;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\SimulationException;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\CastRenderer;
use ZtdQuery\Platform\Postgres\Rewrite\Error\PgSqlErrors;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PdoPlaceholders;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Platform\Postgres\Sql\Transaction\PgSqlTransactionStatementParser;
use ZtdQuery\Platform\Postgres\Sql\Value\PgSqlCastRenderer;
use ZtdQuery\Platform\SchemaParser;
use ZtdQuery\Rewrite\CheckConstraintDialect;
use ZtdQuery\Rewrite\FirstBrokenCheckSelect;
use ZtdQuery\Rewrite\MultiRewritePlan;
use ZtdQuery\Rewrite\RewritePlan;
use ZtdQuery\Rewrite\RewriteStateCommitter;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;
use ZtdQuery\Rewrite\SqlRewriter;
use ZtdQuery\Schema\CheckConstraint;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\Row\GeneratedKeys;
use ZtdQuery\Shadow\ShadowStore;
use ZtdQuery\Sql\TransactionStatement;

/**
 * PostgreSQL rewrite implementation for ZTD.
 *
 * Every statement is analyzed with SQL Semantics against the relations the session holds, and rewritten
 * from that analysis. PDO's positional placeholders `?` are numbered `$1`, `$2`, ... first, and `??`
 * becomes the `?` the server sees, so the statement is read as PostgreSQL reads it.
 *
 * @visibility public
 * @example Compose a rewriter for an empty catalog
 *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
 *     $rewriter->rewrite('SELECT 1')->sql() // => 'SELECT 1'
 */
final class PgSqlRewriter implements SqlRewriter, RewriteStateCommitter, CheckConstraintDialect, ErrorDialect
{
    private PgSqlStatementAnalyzer $analyzer;
    private PgSqlErrors $errors;
    private StatementRewriter $statements;
    private ShadowIdentityAllocator $identities;

    /**
     * Binds the session state; the analyzer decides the grammar release and the search path.
     */
    public function __construct(
        ShadowStore $shadowStore,
        TableDefinitionRegistry $registry,
        SchemaParser $schemaParser,
        ?ViewDefinitionSet $views = null,
        ?PgSqlStatementAnalyzer $analyzer = null,
        ?CastRenderer $castRenderer = null,
    ) {
        $this->analyzer = $analyzer ?? new PgSqlStatementAnalyzer();
        $this->errors = new PgSqlErrors($registry);
        $this->identities = new ShadowIdentityAllocator();
        $this->statements = new StatementRewriter(
            $this->analyzer,
            new PgSqlQueryGuard($this->analyzer),
            $schemaParser,
            $registry,
            $shadowStore,
            $views ?? new ViewDefinitionSet(),
            $this->identities,
            $castRenderer ?? new PgSqlCastRenderer(),
        );
    }

    /**
     * Parses a transaction control statement into a shadow transaction operation.
     *
     * @visibility public
     * @example Ignore nontransaction statements
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $rewriter->transactionStatement('SELECT 1') // => null
     */
    public function transactionStatement(string $sql): ?TransactionStatement
    {
        return (new PgSqlTransactionStatementParser($this->analyzer))->parse((new PdoPlaceholders())->number($sql));
    }

    /**
     * {@inheritDoc}
     *
     * @throws UnsupportedSqlException When SQL is empty, unparseable, or multi-statement.
     * @throws UnknownSchemaException When SQL references unknown tables.
     * @throws InvalidStatementException When ZTD refuses the statement as invalid against the session's relations.
     * @visibility public
     * @example Rewrite a constant read
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $plan = $rewriter->rewrite('SELECT 1');
     *     $plan->sql() // => 'SELECT 1'
     *     $plan->kind() === \ZtdQuery\Rewrite\QueryKind::READ // => true
     */
    public function rewrite(string $sql): RewritePlan
    {
        $statements = $this->analyzer->split((new PdoPlaceholders())->number($sql));
        if ($statements === []) {
            throw new UnsupportedSqlException($sql, 'Empty or unparseable');
        }
        if (count($statements) > 1) {
            throw new UnsupportedSqlException($sql, 'Multi-statement');
        }

        return $this->statements->rewriteStatement($statements[0], $sql);
    }

    /**
     * {@inheritDoc}
     *
     * @throws UnsupportedSqlException When SQL is empty or unparseable.
     * @throws UnknownSchemaException When SQL references unknown tables.
     * @throws InvalidStatementException When ZTD refuses a statement as invalid against the session's relations.
     * @visibility public
     * @example Build ordered plans for multiple reads
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     count($rewriter->rewriteMultiple('SELECT 1; SELECT 2')->plans()) // => 2
     */
    public function rewriteMultiple(string $sql): MultiRewritePlan
    {
        $statements = $this->analyzer->split((new PdoPlaceholders())->number($sql));
        if ($statements === []) {
            throw new UnsupportedSqlException($sql, 'Empty or unparseable');
        }
        $plans = [];
        foreach ($statements as $statement) {
            $plans[] = $this->statements->rewriteStatement($statement, $statement);
        }

        return new MultiRewritePlan($plans);
    }

    /**
     * {@inheritDoc}
     *
     * @visibility public
     * @example Keep statement delimiters inside strings
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $rewriter->splitStatements("SELECT ';'; SELECT 2") // => ["SELECT ';'", 'SELECT 2']
     */
    public function splitStatements(string $sql): array
    {
        return $this->analyzer->split($sql);
    }

    /**
     * {@inheritDoc}
     *
     * @visibility public
     * @example Keep the sequence values a committed statement drew
     *     $registry = new \ZtdQuery\Schema\TableDefinitionRegistry();
     *     $registry->register('users', (new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser())->parse('CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT)'));
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), $registry, new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $rewriter->rewrite("INSERT INTO users (name) VALUES ('Ada')");
     *     $rewriter->commitRewriteState();
     *     str_contains($rewriter->rewrite("INSERT INTO users (name) VALUES ('Bob')")->sql(), 'CAST(2 AS INTEGER) AS "id"') // => true
     */
    public function commitRewriteState(GeneratedKeys $generated = new GeneratedKeys()): void
    {
        $this->identities->commitProjection($generated);
    }

    /**
     * {@inheritDoc}
     *
     * @visibility public
     * @example Return a select with no rows
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $rewriter->emptyResultSelect() // => 'SELECT 1 WHERE FALSE'
     */
    public function emptyResultSelect(): string
    {
        return 'SELECT 1 WHERE FALSE';
    }
    /**
     * Asks PostgreSQL which CHECK constraint of a table the session's rows break first.
     *
     * PostgreSQL evaluates the constraints of a table in the byte order of their names.
     *
     * {@inheritDoc}
     */
    public function checkQuery(string $tableName, array $checks): string
    {
        uksort($checks, static function (int $a, int $b) use ($checks): int {
            $order = strcmp($checks[$a]->name ?? '', $checks[$b]->name ?? '');

            return $order !== 0 ? $order : $a <=> $b;
        });

        return $this->rewrite((new FirstBrokenCheckSelect())->select((new PgSqlIdentifierQuoter())->quote($tableName), $checks))->sql();
    }

    /**
     * Asks PostgreSQL to write each column of the row as it writes it in the `DETAIL` of a refusal: the text of the
     * type's output function, or NULL.
     *
     * {@inheritDoc}
     */
    public function failingRowQuery(string $tableName, array $columns): string
    {
        $quoter = new PgSqlIdentifierQuoter();
        $values = [];
        foreach ($columns as $index => $column) {
            $values[] = sprintf("CASE WHEN num_nulls(%1\$s) = 1 THEN NULL ELSE format('%%s', %1\$s) END AS v%2\$d", $quoter->quote($column), $index);
        }

        return $this->rewrite(sprintf('SELECT %s FROM %s', implode(', ', $values), $quoter->quote($tableName)))->sql();
    }

    /**
     * Refuses a statement as PostgreSQL refuses a row breaking a CHECK constraint: SQLSTATE 23514 naming the
     * relation and the constraint, with the `DETAIL` line describing the row.
     *
     * PostgreSQL writes NULL as `null` and cuts a value longer than 64 bytes at a character boundary, adding `...`.
     *
     * {@inheritDoc}
     */
    public function checkViolation(string $sql, string $tableName, CheckConstraint $check, bool $altered, ?array $failingRow = null): SimulationException
    {
        $name = $check->name ?? $tableName . '_check';
        $message = sprintf('new row for relation "%s" violates check constraint "%s"', $tableName, $name);
        if ($failingRow !== null) {
            $values = array_map(
                static fn (?string $value): string => $value === null ? 'null' : (strlen($value) <= 64 ? $value : mb_strcut($value, 0, 64, 'UTF-8') . '...'),
                $failingRow,
            );
            $message .= sprintf("\nDETAIL:  Failing row contains (%s).", implode(', ', $values));
        }

        return new CheckViolationException($sql, $tableName, $name, $message, '23514');
    }

    /**
     * Words a refusal as PostgreSQL words the error it reports for the same statement.
     *
     * {@inheritDoc}
     *
     * @visibility public
     * @example Word a repeated key as PostgreSQL's SQLSTATE 23505
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $error = $rewriter->refusal(new \ZtdQuery\Exception\DuplicateKeyException('INSERT INTO t VALUES (1)', 't', 'PRIMARY', ['id' => 1]));
     *     $error?->sqlState // => '23505'
     *     $error?->message // => 'duplicate key value violates unique constraint "t_pkey"'
     *     $error?->detail // => 'Key (id)=(1) already exists.'
     */
    public function refusal(SimulationException $refusal): ?DatabaseError
    {
        return $this->errors->refusal($refusal);
    }

    /**
     * {@inheritDoc}
     *
     * ZTD makes PostgreSQL fail no rewritten statement in its place, so no failure stands for a refusal.
     *
     * @visibility public
     * @example No PostgreSQL error stands for a refusal
     *     $rewriter = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter(new \ZtdQuery\Shadow\ShadowStore(), new \ZtdQuery\Schema\TableDefinitionRegistry(), new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser());
     *     $rewriter->raisedRefusal('column "x" does not exist') // => null
     */
    public function raisedRefusal(string $message): ?DatabaseError
    {
        return $this->errors->raisedRefusal($message);
    }
}
