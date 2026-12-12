<?php

declare(strict_types=1);

namespace Tests\Fake;

use LogicException;
use SqlParser\Parser\Node;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\TableSamples;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

/**
 * Shadows and the grammar nodes the shadow collaborators read.
 */
final class Shadows
{
    /**
     * Returns the shadow of `users` with one row and the view `names` over it.
     */
    public static function relations(): ShadowRelations
    {
        return new ShadowRelations([
            'users' => ['rows' => [['id' => 7]], 'columns' => ['id'], 'columnTypes' => ['id' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER')]],
            'names' => ['viewSql' => 'SELECT id FROM users'],
        ]);
    }

    /**
     * Returns the first table reference with a TABLESAMPLE clause, and the clause.
     *
     * @throws LogicException When the SQL is not the statement this reads.
     *
     * @return array{Node, Node}
     */
    public static function sampled(Statement $statement): array
    {
        foreach ((new StatementTokens($statement))->nodes('table_ref') as $tableRef) {
            $sample = TableSamples::child($tableRef, 'tablesample_clause');
            if ($sample !== null) {
                return [$tableRef, $sample];
            }
        }
        throw new LogicException('No TABLESAMPLE');
    }
}
