<?php

declare(strict_types=1);

namespace Bench;

use PhpBench\Attributes as Bench;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;

/**
 * Measures PostgreSQL statement analysis and splitting.
 */
final class ParserBench
{
    private PgSqlStatementAnalyzer $analyzer;

    private string $selectSql = 'SELECT u.id, u.name, o.status FROM users u JOIN orders o ON o.user_id = u.id WHERE u.id = 1';

    private string $insertSql = "INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com')";

    /**
     * Initializes the analyzer before measuring SQL operations.
     */
    public function setUp(): void
    {
        $this->analyzer = new PgSqlStatementAnalyzer();
    }

    /**
     * Analyzes a SELECT query with a join and a filter.
     */
    #[Bench\BeforeMethods('setUp')]
    #[Bench\Revs(250)]
    public function benchAnalyzeSelect(): ?Statement
    {
        return $this->analyzer->analyze($this->selectSql);
    }

    /**
     * Splits a single INSERT statement into statements.
     *
     * @return list<string>
     */
    #[Bench\BeforeMethods('setUp')]
    #[Bench\Revs(250)]
    public function benchSplitInsert(): array
    {
        return $this->analyzer->split($this->insertSql);
    }
}
