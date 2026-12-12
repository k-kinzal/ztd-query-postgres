<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementText;

#[CoversClass(StatementText::class)]
final class StatementTextTest extends TestCase
{
    public function testBodySpansFromTheFirstTokenToTheLastBeforeTheTerminator(): void
    {
        $sql = "  /* lead */ SELECT 1 ; -- tail\n";

        $body = (new StatementText(AnalyzedSql::statement($sql)))->body();

        self::assertNotNull($body);
        self::assertSame('SELECT 1', $body->slice($sql));
    }

    public function testWithoutTerminatorDropsWhatSurroundsTheStatement(): void
    {
        self::assertSame("SELECT ';'", (new StatementText(AnalyzedSql::statement("\n SELECT ';' ;\n")))->withoutTerminator());
    }
}
