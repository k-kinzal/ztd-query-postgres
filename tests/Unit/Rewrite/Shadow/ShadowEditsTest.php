<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Shadow;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Span;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowEdits;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;

#[CoversClass(ShadowEdits::class)]
final class ShadowEditsTest extends TestCase
{
    public function testOfEditsAStatementToReadTheShadowRelations(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id', 'name'], 'columnTypes' => []]]);
        $sql = 'SELECT public.users.id FROM public . users WHERE id = $1';
        $statement = AnalyzedSql::onUsers($sql);

        $edited = SourceText::of($statement)->withEdits((new ShadowEdits($relations))->of($statement))->slice(new Span(0, strlen($sql)));

        self::assertSame('SELECT users.id FROM users WHERE id = $1', $edited);
    }

    public function testShadowedReferencesListsTheReferencesToShadowedRelations(): void
    {
        $relations = new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []]]);
        $statement = AnalyzedSql::statement('WITH c AS (SELECT 1) SELECT * FROM Users, orders, c WHERE EXISTS (SELECT 1 FROM users u)');

        $references = (new ShadowEdits($relations))->shadowedReferences($statement);

        self::assertSame(['users', 'users'], array_map(static fn ($reference): string => $reference->name->name, $references));
    }

    public function testUnqualifiedTableDropsTheSchemaOfATable(): void
    {
        $sql = 'SELECT * FROM "public" . users, orders';
        $statement = AnalyzedSql::statement($sql);
        $references = $statement->tableReferences();
        $edits = new ShadowEdits(new ShadowRelations([]));
        $tokens = new StatementTokens($statement);

        $edit = $edits->unqualifiedTable($references[0], $tokens);

        self::assertNotNull($edit);
        self::assertSame('"public" . ', $edit[0]->slice($sql));
        self::assertSame('', $edit[1]);
        self::assertNull($edits->unqualifiedTable($references[1], $tokens));
    }

    public function testUnqualifiedColumnDropsTheSchemaOfAColumnOfAShadowedTable(): void
    {
        $sql = 'SELECT public.users.id, users.id FROM users';
        $statement = AnalyzedSql::onUsers($sql);
        $columns = $statement->columnReferences();
        $edits = new ShadowEdits(new ShadowRelations(['users' => ['rows' => [], 'columns' => ['id'], 'columnTypes' => []]]));
        $tokens = new StatementTokens($statement);

        $edit = $edits->unqualifiedColumn($columns[0], $tokens);

        self::assertNotNull($edit);
        self::assertSame('public.', $edit[0]->slice($sql));
        self::assertNull($edits->unqualifiedColumn($columns[1], $tokens));
        self::assertNull((new ShadowEdits(new ShadowRelations([])))->unqualifiedColumn($columns[0], $tokens));
    }
}
