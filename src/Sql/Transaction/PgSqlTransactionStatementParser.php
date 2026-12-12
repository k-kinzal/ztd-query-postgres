<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Transaction;

use SqlParser\Lexer\Token;
use SqlSemantics\StatementKind;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Sql\TransactionStatement;
use ZtdQuery\Sql\TransactionStatementParser;

/**
 * Reads the transaction control statements whose effect ZTD tracks: `BEGIN`, `START TRANSACTION`,
 * `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `ROLLBACK TO` and `RELEASE`.
 *
 * A statement with transaction modes or `AND CHAIN`, and two-phase commit, are not read.
 */
final class PgSqlTransactionStatementParser implements TransactionStatementParser
{
    private PgSqlStatementAnalyzer $analyzer;

    /**
     * Creates a parser that reads transaction statements with the analyzer, or with one for the newest supported PostgreSQL release when none is given.
     */
    public function __construct(?PgSqlStatementAnalyzer $analyzer = null)
    {
        $this->analyzer = $analyzer ?? new PgSqlStatementAnalyzer();
    }

    /**
     * Returns the transaction statement, or null when the SQL is not one ZTD tracks.
     */
    public function parse(string $sql): ?TransactionStatement
    {
        $statement = $this->analyzer->analyze($sql);
        if ($statement === null || $statement->kind() !== StatementKind::Transaction) {
            return null;
        }
        $node = (new StatementTokens($statement))->statementNode();
        if ($node === null || !in_array($node->name, ['TransactionStmt', 'TransactionStmtLegacy'], true)) {
            return null;
        }
        $keywords = [];
        $name = null;
        foreach ($node->children as $child) {
            if ($child instanceof Token) {
                $keywords[] = $child->name;
            } elseif ($child->name === 'ColId') {
                $name = TokenDecoder::name($child->tokens()[0]);
            } elseif ($child->tokens() !== [] && $child->name !== 'opt_transaction') {
                return null;
            }
        }

        return match ($keywords) {
            ['BEGIN_P'], ['START', 'TRANSACTION'] => TransactionStatement::begin(),
            ['COMMIT'], ['END_P'] => TransactionStatement::commit(),
            ['ROLLBACK'], ['ABORT_P'] => TransactionStatement::rollback(),
            ['SAVEPOINT'] => $name === null ? null : TransactionStatement::savepoint($name),
            ['ROLLBACK', 'TO'], ['ROLLBACK', 'TO', 'SAVEPOINT'] => $name === null ? null : TransactionStatement::rollbackTo($name),
            ['RELEASE'], ['RELEASE', 'SAVEPOINT'] => $name === null ? null : TransactionStatement::release($name),
            default => null,
        };
    }
}
