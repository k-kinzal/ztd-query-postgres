<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Write;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting;

#[CoversClass(PgSqlRowCounting::class)]
final class PgSqlRowCountingTest extends TestCase
{
    public function testInsertedCountsTheRowOnce(): void
    {
        self::assertSame(1, (new PgSqlRowCounting())->inserted(['id' => 1]));
    }


    public function testUpdatedCountsTheRowOnceChangedOrNot(): void
    {
        $counting = new PgSqlRowCounting();

        self::assertSame([1, 1], [$counting->updated(['id' => 1, 'v' => 'a'], ['id' => 1, 'v' => 'a']), $counting->updated(['id' => 1, 'v' => 'a'], ['id' => 1, 'v' => 'b'])]);
    }
}
