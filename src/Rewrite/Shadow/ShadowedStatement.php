<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Shadow;

use SqlSemantics\Binding\CteDefinition;
use SqlSemantics\Binding\WithClause;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementText;

/**
 * A statement with its shadow edits, and the top-level `WITH` clause the shadow CTEs join.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class ShadowedStatement
{
    private ?WithClause $with;

    private Span $body;

    /**
     * Wraps an analyzed statement and the source text it was read from.
     */
    public function __construct(Statement $statement, private SourceText $source)
    {
        $this->with = self::topLevelWith($statement);
        $this->body = (new StatementText($statement))->body() ?? $statement->span();
    }

    /**
     * Returns the names of the CTEs the statement declares at its top level.
     *
     * @return list<string>
     */
    public function declaredNames(): array
    {
        return $this->with === null ? [] : array_map(static fn (CteDefinition $cte): string => $cte->name, $this->with->ctes);
    }

    /**
     * Returns the statement reading the shadow: the shadow CTEs come first in its top-level `WITH` clause.
     *
     * @param list<string> $ctes
     */
    public function read(array $ctes): string
    {
        $first = $this->with?->ctes[0] ?? null;
        if ($ctes === []) {
            return $this->source->slice($this->body);
        }
        if ($first === null) {
            return 'WITH ' . implode(",\n", $ctes) . "\n" . $this->source->slice($this->body);
        }

        return $this->source->slice(new Span($this->body->start, $first->span->start))
            . implode(",\n", $ctes) . ",\n"
            . $this->source->slice(new Span($first->span->start, $this->body->end));
    }

    /**
     * Returns a select that replaces the statement: the shadow CTEs, the statement's own CTEs, the CTEs
     * the select adds, then the select.
     *
     * @param list<string> $shadow
     * @param list<string> $added
     */
    public function select(array $shadow, array $added, string $select): string
    {
        $ctes = [...$shadow, ...$this->ownCtes(), ...$added];
        if ($ctes === []) {
            return $select;
        }

        return 'WITH ' . ($this->with?->recursive === true ? 'RECURSIVE ' : '') . implode(",\n", $ctes) . "\n" . $select;
    }

    /**
     * Returns the text of the CTEs the statement declares at its top level.
     *
     * @return list<string>
     */
    public function ownCtes(): array
    {
        return array_map(fn (CteDefinition $cte): string => $this->source->slice($cte->span), $this->with->ctes ?? []);
    }

    /**
     * Returns the `WITH` clause of the statement's outermost scope, or null.
     */
    public static function topLevelWith(Statement $statement): ?WithClause
    {
        $root = null;
        foreach ($statement->scopes() as $scope) {
            if ($scope->parentId === null) {
                $root = $scope->id;

                break;
            }
        }
        foreach ($statement->withClauses() as $with) {
            if ($with->scopeId === $root && $with->ctes !== []) {
                return $with;
            }
        }

        return null;
    }
}
