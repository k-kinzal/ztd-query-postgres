<?php

declare(strict_types=1);

namespace Tests\Fake;

use ZtdQuery\Platform\Postgres\PgSqlPlatform;
use ZtdQuery\Rewrite\SqlRewriter;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * A session holding `items (id INTEGER PRIMARY KEY, value INTEGER, label VARCHAR(80))` with the row `(1, -2, 'first')`.
 */
final class ItemsSession
{
    /**
     * Returns the rewriter the platform creates for the session.
     */
    public static function rewriter(): SqlRewriter
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('items', new TableDefinition(
            ['id', 'value', 'label'],
            ['id' => 'INTEGER', 'value' => 'INTEGER', 'label' => 'VARCHAR(80)'],
            ['id'],
            ['id'],
            [],
            [
                'id' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER'),
                'value' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER'),
                'label' => new ColumnDeclaration(ColumnTypeFamily::STRING, 'VARCHAR(80)'),
            ],
        ));
        $store = new ShadowStore();
        $store->set('items', [['id' => 1, 'value' => -2, 'label' => 'first']]);

        return (new PgSqlPlatform())->createRewriter($store, $registry, new ViewDefinitionSet());
    }
}
