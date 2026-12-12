<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\WriteSelect;

#[CoversClass(WriteSelect::class)]
final class WriteSelectTest extends TestCase
{
    public function testHoldsTheSelectAndTheCtesItReads(): void
    {
        $select = new WriteSelect('SELECT 1', ['c AS (SELECT 1)']);

        self::assertSame('SELECT 1', $select->select);
        self::assertSame(['c AS (SELECT 1)'], $select->ctes);
        self::assertSame([], (new WriteSelect('SELECT 2'))->ctes);
    }
}
