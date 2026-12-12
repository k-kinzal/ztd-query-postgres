<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite;

use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\StatementKind;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Rewrite\QueryKind;

/**
 * Classifies PostgreSQL statements into QueryKind categories, from the kind SQL Semantics reports and the
 * grammar node of the statement.
 *
 * Reads, writes and table DDL are simulated. `EXPLAIN` without `ANALYZE` of a write, `SHOW` and `DO` run
 * as written. Transaction control is skipped. A read that writes (a data-modifying `WITH`, `SELECT INTO`)
 * and every other statement are not supported.
 *
 * @visibility public
 * @example Route reads, simulated writes and transactions
 *     $guard = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard();
 *     $guard->classify('SELECT 1') === \ZtdQuery\Rewrite\QueryKind::READ // => true
 *     $guard->classify('TABLE users') === \ZtdQuery\Rewrite\QueryKind::READ // => true
 *     $guard->classify('DELETE FROM users') === \ZtdQuery\Rewrite\QueryKind::WRITE_SIMULATED // => true
 *     $guard->classify('BEGIN') === \ZtdQuery\Rewrite\QueryKind::SKIPPED // => true
 *     $guard->classify('VACUUM') // => null
 */
final class PgSqlQueryGuard
{
    private PgSqlStatementAnalyzer $analyzer;

    /**
     * Reads statements with the given analyzer, or one with the latest grammar and the default search path.
     */
    public function __construct(?PgSqlStatementAnalyzer $analyzer = null)
    {
        $this->analyzer = $analyzer ?? new PgSqlStatementAnalyzer();
    }

    /**
     * Classifies a statement into READ/WRITE_SIMULATED/DDL_SIMULATED/SKIPPED, or null when it is not supported.
     *
     * @visibility public
     * @example Route reads, simulated writes and transactions
     *     $guard = new \ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard();
     *     $guard->classify('VALUES (1)') === \ZtdQuery\Rewrite\QueryKind::READ // => true
     *     $guard->classify('TRUNCATE users') === \ZtdQuery\Rewrite\QueryKind::WRITE_SIMULATED // => true
     *     $guard->classify('VACUUM') // => null
     */
    public function classify(string $sql): ?QueryKind
    {
        $statement = $this->analyzer->analyze($sql);

        return $statement === null ? null : $this->kindOf($statement);
    }

    /**
     * Classifies an analyzed statement.
     */
    public function kindOf(Statement $statement): ?QueryKind
    {
        $node = (new StatementTokens($statement))->statementNode();

        return match ($statement->kind()) {
            StatementKind::Select => $statement->writeClauses() === [] && !$this->selectsInto($statement) ? QueryKind::READ : null,
            StatementKind::Explain => $this->explainsWithoutWriting($statement, $node) ? QueryKind::READ : null,
            StatementKind::Insert, StatementKind::Update, StatementKind::Delete, StatementKind::Merge => QueryKind::WRITE_SIMULATED,
            StatementKind::CreateTable, StatementKind::DropTable, StatementKind::AlterTable => QueryKind::DDL_SIMULATED,
            StatementKind::Admin => $node?->name === 'TruncateStmt' ? QueryKind::WRITE_SIMULATED : null,
            StatementKind::ObjectCommand => $node?->name === 'DoStmt' ? QueryKind::READ : null,
            StatementKind::Session => $node === null ? null : $this->sessionKind($node),
            StatementKind::Transaction => $node !== null && in_array($node->name, ['TransactionStmt', 'TransactionStmtLegacy'], true) && !$this->isTwoPhase($node) ? QueryKind::SKIPPED : null,
            StatementKind::Replace, StatementKind::CreateView, StatementKind::DropView, StatementKind::CreateIndex,
            StatementKind::DropIndex, StatementKind::Ddl, StatementKind::Script => null,
        };
    }

    /**
     * Classifies a session statement: `SHOW` reads, `SET TRANSACTION` is skipped, anything else is refused.
     */
    public function sessionKind(Node $node): ?QueryKind
    {
        return match (true) {
            $node->name === 'VariableShowStmt' => QueryKind::READ,
            $this->setsTransaction($node) => QueryKind::SKIPPED,
            default => null,
        };
    }

    /**
     * Reports whether a statement runs on the database as written: `EXPLAIN`, `SHOW` and `DO`.
     */
    public function runsAsWritten(Statement $statement): bool
    {
        return in_array((new StatementTokens($statement))->statementNode()?->name, ['ExplainStmt', 'VariableShowStmt', 'DoStmt'], true);
    }

    /**
     * Reports whether a `SELECT` creates a table with `INTO`.
     */
    public function selectsInto(Statement $statement): bool
    {
        foreach ((new StatementTokens($statement))->nodes('into_clause') as $into) {
            if ($into->tokens() !== []) {
                return true;
            }
        }

        return false;
    }

    /**
     * Reports whether an `EXPLAIN` leaves the tables alone: it only plans the statement, or it runs
     * (`ANALYZE`) a query that writes nothing.
     */
    public function explainsWithoutWriting(Statement $statement, ?Node $explain): bool
    {
        $analyzes = false;
        $explained = null;
        foreach ($explain->children ?? [] as $child) {
            if ($child instanceof Node && $child->name === 'ExplainableStmt') {
                $explained = $child;
            } elseif ($child instanceof Node && in_array($child->name, ['analyze_keyword', 'utility_option_list'], true)) {
                $analyzes = $analyzes || $this->namesAnalyze($child);
            }
        }
        if (!$analyzes) {
            return true;
        }
        $inner = null;
        foreach ($explained->children ?? [] as $child) {
            if ($child instanceof Node) {
                $inner = $child->name;
            }
        }

        return $inner === 'SelectStmt' && $statement->writeClauses() === [] && !$this->selectsInto($statement);
    }

    /**
     * Reports whether an `EXPLAIN` option list turns `ANALYZE` on.
     */
    public function namesAnalyze(Node $options): bool
    {
        if ($options->name === 'analyze_keyword') {
            return true;
        }
        foreach ($options->find('utility_option_elem') as $option) {
            $tokens = array_values(array_filter($option->tokens(), static fn (Token $token): bool => $token->text !== ''));
            $name = strtolower($tokens[0]->text ?? '');
            $value = strtolower($tokens[1]->text ?? 'true');
            if (in_array($name, ['analyze', 'analyse'], true) && !in_array($value, ['false', 'off', '0'], true)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Reports whether a `SET` statement is `SET TRANSACTION`.
     */
    public function setsTransaction(Node $node): bool
    {
        if ($node->name !== 'VariableSetStmt') {
            return false;
        }
        $tokens = array_values(array_filter($node->tokens(), static fn (Token $token): bool => $token->text !== ''));

        return ($tokens[1] ?? null)?->name === 'TRANSACTION';
    }

    /**
     * Reports whether a transaction statement belongs to two-phase commit.
     */
    public function isTwoPhase(Node $node): bool
    {
        foreach ($node->tokens() as $token) {
            if ($token->name === 'PREPARE' || $token->name === 'PREPARED') {
                return true;
            }
        }

        return false;
    }
}
