<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Analysis;

use SqlSemantics\AnalysisContext;
use SqlSemantics\Schema\TableDeclaration;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TableDeclarations;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * The tables and views of a session, as SQL Semantics analyzes statements against them.
 *
 * The context is complete when the session knows any relation: a table it does not know then does not
 * exist. A session that knows none has nothing to check names against, and statements are analyzed
 * against an open context.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class SessionCatalog
{
    /**
     * Creates the catalog of the session's tables and views.
     */
    public function __construct(
        private PgSqlStatementAnalyzer $analyzer,
        private TableDefinitionRegistry $registry,
        private ShadowStore $shadowStore,
        private ViewDefinitionSet $views,
    ) {
    }

    /**
     * Reports whether the session knows any table or view.
     */
    public function knowsRelations(): bool
    {
        return $this->shadowStore->getAll() !== [] || $this->registry->hasAnyTables() || $this->views->hasAnyViews();
    }

    /**
     * Returns the context statements are analyzed against, or null when the session knows no relation.
     */
    public function context(): ?AnalysisContext
    {
        if (!$this->knowsRelations()) {
            return null;
        }
        $declarations = new TableDeclarations();
        $tables = [];
        foreach ($this->registry->getAll() as $name => $definition) {
            $tables[$name] = $declarations->fromDefinition($name, $definition);
        }
        foreach ($this->shadowStore->getAll() as $name => $rows) {
            $tables[$name] ??= $declarations->fromColumns($name, ShadowRelations::rowColumns($rows));
        }
        $semantics = $this->analyzer->semantics();
        $context = $semantics->context(array_values($tables));
        foreach ($this->views->orderedDefinitions() as $name => $definition) {
            if (isset($tables[$name])) {
                continue;
            }
            $tables[$name] = $this->view($declarations, $name, $definition->query, $context);
            $context = $semantics->context(array_values($tables));
        }

        return $context;
    }

    /**
     * Declares a view from the shape of its query, analyzed against the relations declared before it.
     */
    public function view(TableDeclarations $declarations, string $name, string $query, AnalysisContext $context): TableDeclaration
    {
        $shape = $this->analyzer->analyze($query, $context)?->shape();

        return $declarations->fromViewFields($name, $shape->fields ?? [], $shape->complete ?? false);
    }
}
