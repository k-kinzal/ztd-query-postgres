<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlSemantics\AnalysisContext;
use SqlSemantics\AnalysisException;
use SqlSemantics\Platform\PostgreSql\Contract\ParameterStyle;
use SqlSemantics\Platform\PostgreSql\Contract\SearchPath;
use SqlSemantics\Platform\PostgreSql\Semantics;
use SqlSemantics\Platform\PostgreSql\Statement;

/**
 * Reads PostgreSQL statements with the PostgreSQL grammar through SQL Semantics.
 *
 * Every decision ZTD takes about a statement (its kind, the tables it reads, its clauses and their spans)
 * comes from the analysis this class returns, never from scanning the SQL text. Statements are read as PDO
 * sends them: `$1` and `:name` are parameters, and so is `?` once {@see PdoPlaceholders} has numbered it.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class PgSqlStatementAnalyzer
{
    /** @var array<string, Semantics> */
    private static array $shared = [];

    private Semantics $semantics;

    /**
     * Reads with the given grammar release (`pg-16.6`, `pg-17.2`; the latest when null) and search path
     * (`public` when null). Analyzers with the same release and search path share one semantics.
     */
    public function __construct(?string $grammarVersion = null, ?SearchPath $searchPath = null)
    {
        $key = ($grammarVersion ?? '') . '|' . implode(',', $searchPath->schemas ?? []);
        $this->semantics = self::$shared[$key] ??= new Semantics($grammarVersion, null, ParameterStyle::Named, $searchPath);
    }

    /**
     * Returns the semantics the statements are read with.
     */
    public function semantics(): Semantics
    {
        return $this->semantics;
    }

    /**
     * Analyzes one statement, or returns null when it is not exactly one statement SQL Semantics can read.
     */
    public function analyze(string $sql, ?AnalysisContext $context = null): ?Statement
    {
        try {
            $statement = $this->semantics->inspect($sql, $context);
        } catch (AnalysisException) {
            return null;
        }
        if ((new StatementText($statement))->body() === null || (new StatementTokens($statement))->statementCount() !== 1) {
            return null;
        }

        return $statement;
    }

    /**
     * Returns why SQL Semantics cannot analyze the statement, or null when it can.
     */
    public function failure(string $sql, ?AnalysisContext $context = null): ?AnalysisException
    {
        try {
            $this->semantics->inspect($sql, $context);
        } catch (AnalysisException $exception) {
            return $exception;
        }

        return null;
    }

    /**
     * Splits a script into its statements, without their terminators. A script the grammar cannot split
     * is returned whole, so that its single piece is refused when it is analyzed.
     *
     * @return list<string>
     */
    public function split(string $sql): array
    {
        try {
            $pieces = $this->semantics->split($sql);
        } catch (AnalysisException) {
            return trim($sql, " \n\r\t\v\x00") === '' ? [] : [$sql];
        }
        $statements = [];
        foreach ($pieces as $piece) {
            $statement = $this->analyze($piece);
            if ($statement === null) {
                if ($this->hasTokens($piece)) {
                    $statements[] = $piece;
                }

                continue;
            }
            $statements[] = (new StatementText($statement))->withoutTerminator();
        }

        return $statements;
    }

    /**
     * Reports whether a piece of a script holds anything but whitespace, comments and terminators.
     */
    public function hasTokens(string $piece): bool
    {
        try {
            return (new StatementText($this->semantics->inspect($piece)))->body() !== null;
        } catch (AnalysisException) {
            return trim($piece, " \n\r\t\v\x00") !== '';
        }
    }
}
