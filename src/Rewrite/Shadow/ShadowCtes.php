<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Shadow;

use SqlSemantics\AnalysisContext;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Platform\CastRenderer;
use ZtdQuery\Platform\IdentifierQuoter;
use ZtdQuery\Platform\Postgres\Rewrite\GeneratedColumn\PgSqlGeneratedColumnProjector;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementText;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Platform\Postgres\Sql\Value\PgSqlCastRenderer;
use ZtdQuery\Platform\Postgres\Sql\Value\PgSqlValueRenderer;
use ZtdQuery\Platform\ValueRenderer;

/**
 * The CTEs that hold the shadowed tables and views a statement reads.
 *
 * Only the relations the statement reads get a CTE, and every relation a view or a partition reads gets
 * one before it, so the CTEs can be listed in order without `WITH RECURSIVE`.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class ShadowCtes
{
    private IdentifierQuoter $quoter;

    private ShadowCteRenderer $renderer;

    /**
     * Creates the renderer of the CTEs that shadow the session's tables.
     */
    public function __construct(
        private ShadowRelations $relations,
        private PgSqlStatementAnalyzer $analyzer,
        private ?AnalysisContext $context = null,
        ?CastRenderer $castRenderer = null,
        ?IdentifierQuoter $quoter = null,
        ?ValueRenderer $valueRenderer = null,
    ) {
        $castRenderer ??= new PgSqlCastRenderer();
        $this->quoter = $quoter ?? new PgSqlIdentifierQuoter();
        $this->renderer = new ShadowCteRenderer(
            $castRenderer,
            new PgSqlGeneratedColumnProjector(),
            $this->quoter,
            $valueRenderer ?? new PgSqlValueRenderer($castRenderer),
        );
    }

    /**
     * Returns the CTE definitions a statement needs, dependencies first. Names the statement declares as
     * CTEs itself get none.
     *
     * @param list<string> $declared
     *
     * @return list<string>
     */
    public function for(Statement $statement, array $declared = []): array
    {
        $definitions = array_fill_keys($declared, null);
        foreach ($this->referencedNames($statement) as $name) {
            $this->resolve($name, $definitions);
        }

        return array_values(array_filter($definitions, static fn (?string $definition): bool => $definition !== null));
    }

    /**
     * Adds the definition of a relation after those of the relations it reads.
     *
     * @param array<string, string|null> $definitions
     */
    public function resolve(string $name, array &$definitions): void
    {
        if (array_key_exists($name, $definitions)) {
            return;
        }
        $definitions[$name] = null;
        $dependencies = [];
        $definition = $this->definition($name, $dependencies);
        foreach ($dependencies as $dependency) {
            $this->resolve($dependency, $definitions);
        }
        unset($definitions[$name]);
        $definitions[$name] = $definition;
    }

    /**
     * @return list<string>
     */
    public function referencedNames(Statement $statement): array
    {
        return array_map(
            static fn ($reference): string => $reference->name->name,
            (new ShadowEdits($this->relations))->shadowedReferences($statement),
        );
    }

    /**
     * @param list<string> $pending
     */
    public function definition(string $name, array &$pending): ?string
    {
        $relation = $this->relations->get($name);
        if ($relation === null) {
            return null;
        }
        if (isset($relation['viewSql'])) {
            return $this->quoter->quote($name) . ' AS MATERIALIZED (' . $this->body($relation['viewSql'], $pending) . ')';
        }
        if (isset($relation['sourceSql'])) {
            return $this->quoter->quote($name) . ' AS MATERIALIZED (' . $this->body($relation['sourceSql'], $pending) . ')';
        }
        $columns = $relation['columns'];
        $rows = $relation['rows'];
        if ($columns === [] && $rows === []) {
            return null;
        }
        if ($columns === []) {
            $columns = ShadowRelations::rowColumns($rows);
        }

        return $this->renderer->generateCte($name, $rows, array_values($columns), $relation['columnTypes'], $relation['generatedExpressions'] ?? []);
    }

    /**
     * Rewrites the query of a view or partition to read the shadow, collecting the relations it reads. The
     * query is analyzed against the session's relations, so that a column named with its schema and table
     * is read from the shadow.
     *
     * @param list<string> $pending
     */
    public function body(string $query, array &$pending): string
    {
        $view = $this->analyzer->analyze($query, $this->context);
        if ($view === null) {
            return $query;
        }
        array_push($pending, ...$this->referencedNames($view));
        $source = SourceText::of($view)->withEdits((new ShadowEdits($this->relations))->of($view));
        $body = (new StatementText($view))->body();

        return $body === null ? $query : $source->slice($body);
    }
}
