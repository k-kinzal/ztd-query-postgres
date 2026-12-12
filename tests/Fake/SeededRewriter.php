<?php

declare(strict_types=1);

namespace Tests\Fake;

use ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard;
use ZtdQuery\Platform\Postgres\Rewrite\StatementRewriter;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Value\PgSqlCastRenderer;
use ZtdQuery\Rewrite\ShadowIdentityAllocator;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * A statement rewriter over a session holding `users (id INTEGER PRIMARY KEY, name TEXT)` with the row `(7, 'Ada')`.
 */
final class SeededRewriter
{
    /**
     * Returns the rewriter, the registry it declares tables in and the shadow store it writes.
     *
     * @return array{StatementRewriter, TableDefinitionRegistry, ShadowStore}
     */
    public static function withUsers(): array
    {
        $registry = AnalyzedSql::users();
        $store = self::store();
        $analyzer = new PgSqlStatementAnalyzer();

        return [new StatementRewriter(
            $analyzer,
            new PgSqlQueryGuard($analyzer),
            new PgSqlSchemaParser($analyzer),
            $registry,
            $store,
            new ViewDefinitionSet(),
            new ShadowIdentityAllocator(),
            new PgSqlCastRenderer(),
        ), $registry, $store];
    }

    /**
     * Returns the WITH clause that shadows the session's `users` row.
     */
    public static function shadow(): string
    {
        return 'WITH "users" AS MATERIALIZED (SELECT CAST(\'7\' AS INTEGER) AS "id", CAST(\'Ada\' AS TEXT) AS "name")';
    }

    /**
     * Returns the shadow rows of the session.
     */
    public static function store(): ShadowStore
    {
        $store = new ShadowStore();
        $store->set('users', [['id' => 7, 'name' => 'Ada']]);

        return $store;
    }
}
