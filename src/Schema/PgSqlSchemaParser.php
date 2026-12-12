<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema;

use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\StatementKind;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\SchemaParser;
use ZtdQuery\Schema\TableDefinition;

/**
 * PostgreSQL implementation of SchemaParser.
 *
 * Builds table definitions from `CREATE TABLE` statements, as SQL Semantics reads them.
 *
 * @visibility public
 * @example Read primary keys from table DDL
 *     (new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser())->parse('CREATE TABLE users (id INTEGER PRIMARY KEY)')?->primaryKeys // => ['id']
 */
final class PgSqlSchemaParser implements SchemaParser
{
    private PgSqlStatementAnalyzer $analyzer;

    /**
     * Creates a parser that reads CREATE TABLE statements with the analyzer, or with one for the newest supported PostgreSQL release when none is given.
     */
    public function __construct(?PgSqlStatementAnalyzer $analyzer = null)
    {
        $this->analyzer = $analyzer ?? new PgSqlStatementAnalyzer();
    }

    /**
     * Returns the definition a `CREATE TABLE` declares, or null when the SQL declares no table ZTD can hold.
     *
     * @visibility public
     * @example Read columns and the primary key from a table definition
     *     $definition = (new \ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser())->parse('CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)');
     *     $definition?->columns // => ['id', 'name']
     *     $definition?->primaryKeys // => ['id']
     */
    public function parse(string $createTableSql): ?TableDefinition
    {
        $statement = $this->analyzer->analyze($createTableSql);

        return $statement === null ? null : $this->fromStatement($statement);
    }

    /**
     * Returns the definition an analyzed `CREATE TABLE` declares, or null when it is not one or PostgreSQL would refuse it.
     */
    public function fromStatement(Statement $statement): ?TableDefinition
    {
        if ($statement->kind() !== StatementKind::CreateTable || $statement->hasErrors()) {
            return null;
        }
        $declaration = $statement->declarations()[0] ?? null;
        if ($declaration === null || $declaration->querySpan !== null) {
            return null;
        }

        return (new Create\DeclaredTable())->definition($declaration, $statement);
    }
}
