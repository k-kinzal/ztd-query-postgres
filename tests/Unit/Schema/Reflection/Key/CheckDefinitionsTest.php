<?php

declare(strict_types=1);

namespace Tests\Unit\Schema\Reflection\Key;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Connection\StatementInterface;
use ZtdQuery\Platform\Postgres\Schema\Reflection\Key\CheckDefinitions;

#[CoversClass(CheckDefinitions::class)]
final class CheckDefinitionsTest extends TestCase
{
    public function testDefinitionsNamesEachCheckAndSkipsInvalidMetadata(): void
    {
        $statement = self::createStub(StatementInterface::class);
        $statement->method('fetchAll')->willReturn([
            ['constraint_name' => 'stock_qty_check', 'definition' => 'CHECK ((qty >= 0))'],
            ['constraint_name' => 'say "hi"', 'definition' => 'CHECK ((qty < 100)) NO INHERIT'],
            ['constraint_name' => null, 'definition' => 'CHECK ((qty < 9))'],
            ['constraint_name' => 'other', 'definition' => 'NOT NULL qty'],
        ]);

        self::assertSame(
            ['CONSTRAINT "stock_qty_check" CHECK ((qty >= 0))', 'CONSTRAINT "say ""hi""" CHECK ((qty < 100)) NO INHERIT'],
            (new CheckDefinitions())->definitions($statement),
        );
    }

    public function testDefinitionsIsEmptyWhenTheQueryFailed(): void
    {
        self::assertSame([], (new CheckDefinitions())->definitions(false));
    }
}
