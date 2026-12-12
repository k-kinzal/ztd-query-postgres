<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\SessionCatalog;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TableDeclarations;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinition;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(SessionCatalog::class)]
final class SessionCatalogTest extends TestCase
{
    public function testKnowsRelationsWhenTheSessionHoldsAny(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();
        $store = new ShadowStore();

        self::assertFalse((new SessionCatalog($analyzer, new TableDefinitionRegistry(), $store, new ViewDefinitionSet()))->knowsRelations());
        $store->set('logs', [['id' => 1]]);
        self::assertTrue((new SessionCatalog($analyzer, new TableDefinitionRegistry(), $store, new ViewDefinitionSet()))->knowsRelations());
    }

    public function testContextDeclaresTablesShadowRowsAndViews(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();
        $store = new ShadowStore();
        $store->set('logs', [['id' => 1, 'message' => 'm']]);
        $views = new ViewDefinitionSet();
        $views->register('names', new ViewDefinition('SELECT name FROM users', ['users']));

        $context = (new SessionCatalog($analyzer, AnalyzedSql::users(), $store, $views))->context();

        self::assertNotNull($context);
        $statement = $analyzer->analyze('SELECT names.name, logs.message, users.id FROM names, logs, users', $context);
        self::assertNotNull($statement);
        self::assertFalse($statement->hasErrors());
        self::assertTrue($analyzer->analyze('SELECT names.nope FROM names', $context)?->hasErrors());
        self::assertNull((new SessionCatalog($analyzer, new TableDefinitionRegistry(), new ShadowStore(), new ViewDefinitionSet()))->context());
    }

    public function testViewDeclaresTheColumnsOfItsQuery(): void
    {
        $analyzer = new PgSqlStatementAnalyzer();
        $catalog = new SessionCatalog($analyzer, AnalyzedSql::users(), new ShadowStore(), new ViewDefinitionSet());
        $context = $catalog->context();
        self::assertNotNull($context);

        $view = $catalog->view(new TableDeclarations(), 'names', 'SELECT name AS label FROM users', $context);

        self::assertSame(['label'], array_map(static fn ($column): string => $column->name, $view->columns));
    }
}
