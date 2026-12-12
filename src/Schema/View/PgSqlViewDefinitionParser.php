<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema\View;

use SqlSemantics\StatementKind;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementText;
use ZtdQuery\Schema\ViewDefinition;

/**
 * Reads the query of a view and the tables it reads, as SQL Semantics analyzes them.
 */
final class PgSqlViewDefinitionParser
{
    private PgSqlStatementAnalyzer $analyzer;

    /**
     * Creates a parser that reads view queries with the analyzer, or with one for the newest supported PostgreSQL release when none is given.
     */
    public function __construct(?PgSqlStatementAnalyzer $analyzer = null)
    {
        $this->analyzer = $analyzer ?? new PgSqlStatementAnalyzer();
    }

    /**
     * Returns the definition of a view whose query is given, without its terminator. A query SQL
     * Semantics cannot read is kept as it is, with no table.
     */
    public function fromQuery(string $query): ViewDefinition
    {
        $statement = $this->analyzer->analyze($query);
        if ($statement === null) {
            return new ViewDefinition($query, []);
        }
        $names = [];
        foreach ($statement->externalTableReferences() as $reference) {
            $names[$reference->name->name] ??= $reference->name->name;
        }

        return new ViewDefinition((new StatementText($statement))->withoutTerminator(), array_values($names));
    }

    /**
     * Returns the definition a `CREATE VIEW` declares, or null when the SQL is not one.
     */
    public function fromCreateStatement(string $sql): ?ViewDefinition
    {
        $statement = $this->analyzer->analyze($sql);
        $query = $statement?->kind() === StatementKind::CreateView ? $statement->declarations()[0]->querySpan ?? null : null;

        return $query === null ? null : $this->fromQuery($query->slice($sql));
    }
}
