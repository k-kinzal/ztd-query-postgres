<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres;

use ZtdQuery\Connection\ConnectionInterface;
use ZtdQuery\Platform;
use ZtdQuery\Platform\AbortingTransactions;
use ZtdQuery\Platform\CopySupport;
use ZtdQuery\Platform\ParameterBindingCompiler;
use ZtdQuery\Platform\Postgres\Connection\Copy\PgSqlCopySupport;
use ZtdQuery\Platform\Postgres\Connection\Parameter\PgSqlPdoParameterBindingCompiler;
use ZtdQuery\Platform\Postgres\Connection\Result\PgSqlPdoResultColumnTypeResolver;
use ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaReflector;
use ZtdQuery\Platform\Postgres\Schema\ServerDialect;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\ResultColumnTypeResolver;
use ZtdQuery\Rewrite\SqlRewriter;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Database semantics for PostgreSQL.
 *
 * Inject this platform into a QueryExecutor or a driver adapter. Each executor owns
 * its session state and receives an independent rewrite pipeline.
 * @visibility public
 * @example Inject database semantics without creating a session
 *     $platform = new \ZtdQuery\Platform\Postgres\PgSqlPlatform();
 *     $platform instanceof \ZtdQuery\Platform // => true
 */
final class PgSqlPlatform implements Platform, AbortingTransactions
{
    private ?PgSqlStatementAnalyzer $analyzer = null;

    /**
     * {@inheritDoc}
     */
    public function reflectSchema(ConnectionInterface $connection): TableDefinitionRegistry
    {
        $this->analyzer = (new ServerDialect())->analyzer($connection);
        $schemaParser = new PgSqlSchemaParser($this->analyzer);
        $registry = new TableDefinitionRegistry();

        $reflector = new PgSqlSchemaReflector($connection);
        (new Schema\PgSqlSchemaInitializer())->populate($connection, $reflector, $schemaParser, $registry);

        return $registry;
    }

    /**
     * {@inheritDoc}
     */
    public function reflectViews(ConnectionInterface $connection): ViewDefinitionSet
    {
        $reflector = new PgSqlSchemaReflector($connection);
        $views = new ViewDefinitionSet();
        foreach ($reflector->reflectViews() as $viewName => $definition) {
            $views->register($viewName, $definition);
        }

        return $views;
    }

    /**
     * {@inheritDoc}
     */
    public function createRewriter(ShadowStore $store, TableDefinitionRegistry $registry, ViewDefinitionSet $views): SqlRewriter
    {
        return new PgSqlRewriter($store, $registry, new PgSqlSchemaParser($this->analyzer), $views, $this->analyzer);
    }

    /**
     * {@inheritDoc}
     */
    public function copySupport(): CopySupport
    {
        return new PgSqlCopySupport();
    }

    /**
     * {@inheritDoc}
     */
    public function parameterBindingCompiler(): ParameterBindingCompiler
    {
        return new PgSqlPdoParameterBindingCompiler();
    }

    /**
     * {@inheritDoc}
     */
    public function resultColumnTypeResolver(): ResultColumnTypeResolver
    {
        return new PgSqlPdoResultColumnTypeResolver();
    }
}
