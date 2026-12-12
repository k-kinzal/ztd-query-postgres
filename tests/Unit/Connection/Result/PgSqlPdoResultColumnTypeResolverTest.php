<?php

declare(strict_types=1);

namespace Tests\Unit\Connection\Result;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Connection\Result\PgSqlPdoResultColumnTypeResolver;
use ZtdQuery\Platform\Postgres\Schema\PgSqlColumnTypeMapper;
use ZtdQuery\Schema\ColumnTypeFamily;

#[CoversClass(PgSqlPdoResultColumnTypeResolver::class)]
#[UsesClass(PgSqlColumnTypeMapper::class)]
final class PgSqlPdoResultColumnTypeResolverTest extends TestCase
{
    public function testResolveRestoresPostgreSqlCharacterTypeLength(): void
    {
        $resolver = new PgSqlPdoResultColumnTypeResolver();

        $varchar = $resolver->resolve(['native_type' => 'varchar', 'len' => -1, 'precision' => 34]);
        $char = $resolver->resolve(['native_type' => 'bpchar', 'len' => -1, 'precision' => 8]);

        self::assertSame(ColumnTypeFamily::STRING, $varchar->family);
        self::assertSame('VARCHAR(30)', $varchar->nativeType);
        self::assertSame(ColumnTypeFamily::STRING, $char->family);
        self::assertSame('CHAR(4)', $char->nativeType);
        self::assertSame('CHAR(1)', $resolver->resolve(['native_type' => 'bpchar', 'precision' => 5])->nativeType);
    }

    public function testPreservesTypesWithoutApplicableLength(): void
    {
        $resolver = new PgSqlPdoResultColumnTypeResolver();

        self::assertSame('int4', $resolver->resolve(['native_type' => 'int4', 'precision' => 8])->nativeType);
        self::assertSame('VARCHAR(8)', $resolver->resolve(['native_type' => 'VARCHAR(8)', 'precision' => 24])->nativeType);
        self::assertSame('varchar', $resolver->resolve(['native_type' => 'varchar', 'precision' => -1])->nativeType);
        self::assertSame('varchar', $resolver->resolve(['native_type' => 'varchar', 'precision' => 0])->nativeType);
        self::assertSame('varchar', $resolver->resolve(['native_type' => 'varchar', 'precision' => 4])->nativeType);
        self::assertSame('varchar', $resolver->resolve(['native_type' => 'varchar', 'precision' => '8'])->nativeType);
        self::assertSame('varchar', $resolver->resolve(['native_type' => 'varchar'])->nativeType);
        self::assertSame('', $resolver->resolve(['native_type' => null])->nativeType);
    }

    public function testNormalizesPostgreSqlDriverArrayTypeNames(): void
    {
        $resolver = new PgSqlPdoResultColumnTypeResolver();

        $integers = $resolver->resolve(['native_type' => '_int4', 'precision' => -1]);
        $strings = $resolver->resolve(['native_type' => '_varchar', 'precision' => -1]);

        self::assertSame(ColumnTypeFamily::INTEGER, $integers->family);
        self::assertSame('int4[]', $integers->nativeType);
        self::assertSame(ColumnTypeFamily::STRING, $strings->family);
        self::assertSame('varchar[]', $strings->nativeType);
        self::assertSame('VARCHAR(3)[]', $resolver->resolve(['native_type' => '_varchar', 'precision' => 7])->nativeType);
    }

    public function testResolveRestoresBitNumericAndTimeModifiers(): void
    {
        $resolver = new PgSqlPdoResultColumnTypeResolver();

        self::assertSame('BIT(8)', $resolver->resolve(['native_type' => 'bit', 'precision' => 8])->nativeType);
        self::assertSame('VARBIT(5)', $resolver->resolve(['native_type' => 'varbit', 'precision' => 5])->nativeType);
        self::assertSame('varbit', $resolver->resolve(['native_type' => 'varbit', 'precision' => -1])->nativeType);
        self::assertSame(ColumnTypeFamily::DECIMAL, $resolver->resolve(['native_type' => 'numeric', 'precision' => 393222])->family);
        self::assertSame('NUMERIC(6,2)', $resolver->resolve(['native_type' => 'numeric', 'precision' => 393222])->nativeType);
        self::assertSame('NUMERIC(5,0)', $resolver->resolve(['native_type' => 'numeric', 'precision' => 327684])->nativeType);
        self::assertSame('numeric', $resolver->resolve(['native_type' => 'numeric', 'precision' => -1])->nativeType);
        self::assertSame('TIMESTAMP(0)', $resolver->resolve(['native_type' => 'timestamp', 'precision' => 0])->nativeType);
        self::assertSame('TIMESTAMPTZ(3)', $resolver->resolve(['native_type' => 'timestamptz', 'precision' => 3])->nativeType);
        self::assertSame('timestamp', $resolver->resolve(['native_type' => 'timestamp', 'precision' => -1])->nativeType);
        self::assertSame('interval', $resolver->resolve(['native_type' => 'interval', 'precision' => 2147418112])->nativeType);
    }

    public function testModifiedReadsNegativeNumericScales(): void
    {
        self::assertSame('NUMERIC(5,-2)', (new PgSqlPdoResultColumnTypeResolver())->modified('numeric', ((5 << 16) | (-2 & 0x7FF)) + 4));
        self::assertSame('TIMETZ(1)', (new PgSqlPdoResultColumnTypeResolver())->modified('timetz', 1));
        self::assertSame('time', (new PgSqlPdoResultColumnTypeResolver())->modified('time', 7));
    }
}
