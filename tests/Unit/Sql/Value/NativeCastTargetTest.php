<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Value;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(\ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::class)]
final class NativeCastTargetTest extends TestCase
{
    public function testIntegerPreservesWidths(): void
    {
        self::assertSame('SMALLINT', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::integer('int2'));
        self::assertSame('BIGINT', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::integer('BIGSERIAL'));
        self::assertSame('INTEGER', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::integer('INTEGER'));
    }

    public function testDecimalPreservesPrecision(): void
    {
        self::assertSame('NUMERIC(10,2)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::decimal('decimal(10,2)'));
        self::assertSame('NUMERIC(8,0)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::decimal('NUMERIC(8)'));
        self::assertSame('NUMERIC', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::decimal('DECIMAL'));
        self::assertSame('NUMERIC(5,-2)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::decimal('numeric(5, -2)'));
    }

    public function testStringPreservesBounds(): void
    {
        self::assertSame('VARCHAR(20)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('varchar(20)'));
        self::assertSame('VARCHAR', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('CHARACTER VARYING'));
        self::assertSame('VARCHAR(20)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('character varying(20)'));
        self::assertSame('CHAR(5)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('CHAR(5)'));
        self::assertSame('CHAR(5)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('bpchar(5)'));
        self::assertSame('CHAR(1)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('character'));
        self::assertSame('BPCHAR', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('bpchar'));
        self::assertSame('NAME', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('name'));
        self::assertSame('TEXT', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('text'));
    }

    public function testTemporalPreservesPrecisionAndTimeZone(): void
    {
        self::assertSame('TIMESTAMP(3) WITH TIME ZONE', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('timestamptz(3)', 'TIMESTAMP'));
        self::assertSame('TIMESTAMP(0) WITH TIME ZONE', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('timestamp(0)  with time zone', 'TIMESTAMP'));
        self::assertSame('TIMESTAMP', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('TIMESTAMP WITHOUT TIME ZONE', 'TIMESTAMP'));
        self::assertSame('TIME WITH TIME ZONE', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('timetz', 'TIME'));
        self::assertSame('TIME(2)', \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('time(2)', 'TIME'));
    }
}
