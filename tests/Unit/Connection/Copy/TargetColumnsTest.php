<?php

declare(strict_types=1);

namespace Tests\Unit\Connection\Copy;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(\ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns::class)]
final class TargetColumnsTest extends TestCase
{
    public function testRelationParts(): void
    {
        self::assertSame(['public', 'Users'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->relationParts('public."Users"'));

        self::assertSame(['users'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->relationParts('users'));
    }

    public function testColumns(): void
    {
        self::assertSame(['id', 'name'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->columns(null, new \ZtdQuery\Schema\TableDefinition(['id', 'name'], ['id' => 'INTEGER', 'name' => 'TEXT'], ['id'], [], [])));

        self::assertSame(['name', 'id'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->columns('name,id', new \ZtdQuery\Schema\TableDefinition(['id', 'name'], ['id' => 'INTEGER', 'name' => 'TEXT'], ['id'], [], [])));
    }

    public function testRelationPartsFoldUnquotedNamesAndKeepQuotedOnes(): void
    {
        self::assertSame(['Public', 'a"b'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->relationParts('"Public"."a""b"'));
        self::assertSame(['public', 'users'], (new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns())->relationParts('PUBLIC . Users'));
    }

    public function testNamesReadsSeparatedNames(): void
    {
        $columns = new \ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns();

        self::assertSame(['id', 'Name'], $columns->names('ID , "Name"', ',', 'column list'));
        self::assertSame(['public', 'a"b'], $columns->names('public."a""b"', '.', 'table name'));
    }
}
