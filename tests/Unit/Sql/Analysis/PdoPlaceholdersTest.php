<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PdoPlaceholders;

#[CoversClass(PdoPlaceholders::class)]
final class PdoPlaceholdersTest extends TestCase
{
    public function testNumberNumbersPlaceholdersAndReadsDoubledQuestionMarks(): void
    {
        $placeholders = new PdoPlaceholders();

        self::assertSame("SELECT \$1, \$2 FROM t WHERE a= \$3 AND b ? 'k' AND c ?| \$4", $placeholders->number("SELECT ?, ? FROM t WHERE a=? AND b ?? 'k' AND c ??| ?"));
        self::assertSame("SELECT '?', \"?\", \$\$?\$\$ -- ?\n, \$1", $placeholders->number("SELECT '?', \"?\", \$\$?\$\$ -- ?\n, ?"));
        self::assertSame('SELECT 1', $placeholders->number('SELECT 1'));
    }

    public function testOperatorReadsTheQuestionMarksOfOneOperator(): void
    {
        $next = 1;
        $placeholders = new PdoPlaceholders();

        self::assertSame('= $1', $placeholders->operator('=?', $next));
        self::assertSame('?|', $placeholders->operator('??|', $next));
        self::assertSame('$2', $placeholders->operator('?', $next));
        self::assertSame(3, $next);
    }

    public function testJoinsRecognizesCharactersThatContinueAToken(): void
    {
        self::assertTrue(PdoPlaceholders::joins('a'));
        self::assertTrue(PdoPlaceholders::joins('_'));
        self::assertTrue(PdoPlaceholders::joins('$'));
        self::assertFalse(PdoPlaceholders::joins(' '));
        self::assertFalse(PdoPlaceholders::joins(''));
    }
}
