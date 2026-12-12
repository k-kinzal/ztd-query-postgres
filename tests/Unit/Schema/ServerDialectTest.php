<?php

declare(strict_types=1);

namespace Tests\Unit\Schema;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\RowsConnection;
use ZtdQuery\Platform\Postgres\Schema\ServerDialect;

#[CoversClass(ServerDialect::class)]
final class ServerDialectTest extends TestCase
{
    public function testAnalyzerReadsTheGrammarOfTheServerRelease(): void
    {
        $sql = 'MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE RETURNING 1';

        self::assertNull((new ServerDialect())->analyzer(new RowsConnection([['version' => '160004']]))->analyze($sql));
        self::assertNotNull((new ServerDialect())->analyzer(new RowsConnection([['version' => '170002']]))->analyze($sql));
    }

    public function testGrammarVersionFollowsTheServerMajorVersion(): void
    {
        $dialect = new ServerDialect();

        self::assertSame('pg-16.6', $dialect->grammarVersion(new RowsConnection([['version' => '160004']])));
        self::assertSame('pg-17.2', $dialect->grammarVersion(new RowsConnection([['version' => '170002']])));
        self::assertSame('pg-17.2', $dialect->grammarVersion(new RowsConnection([['version' => '180000']])));
        self::assertNull($dialect->grammarVersion(new RowsConnection([['version' => 'unknown']])));
        self::assertNull($dialect->grammarVersion(new RowsConnection(null)));
    }

    public function testSearchPathListsTheSchemasInOrder(): void
    {
        $dialect = new ServerDialect();

        self::assertSame(['app', 'public'], $dialect->searchPath(new RowsConnection([['name' => 'app'], ['name' => ''], ['name' => 'public']]))?->schemas);
        self::assertNull($dialect->searchPath(new RowsConnection([])));
        self::assertNull($dialect->searchPath(new RowsConnection(null)));
    }
}
