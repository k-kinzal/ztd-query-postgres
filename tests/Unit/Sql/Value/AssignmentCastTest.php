<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Value;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Sql\Value\AssignmentCast;
use ZtdQuery\Platform\Postgres\Sql\Value\CastTypeMapper;
use ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

#[CoversClass(AssignmentCast::class)]
#[UsesClass(CastTypeMapper::class)]
#[UsesClass(NativeCastTarget::class)]
final class AssignmentCastTest extends TestCase
{
    /**
     * @return iterable<string, array{ColumnTypeFamily, string, string}>
     */
    public static function providerTypes(): iterable
    {
        yield 'VARCHAR(n)' => [ColumnTypeFamily::STRING, 'character varying(5)', 'pg_catalog."varchar"(CAST(v AS VARCHAR), 9, false)'];
        yield 'CHAR(n)' => [ColumnTypeFamily::STRING, 'CHAR(10)', 'pg_catalog."bpchar"(CAST(v AS BPCHAR), 14, false)'];
        yield 'CHAR without a length' => [ColumnTypeFamily::STRING, 'character', 'pg_catalog."bpchar"(CAST(v AS BPCHAR), 5, false)'];
        yield 'BIT(n)' => [ColumnTypeFamily::UNKNOWN, 'BIT(8)', 'pg_catalog."bit"(CAST(v AS "bit"), 8, false)'];
        yield 'BIT VARYING(n)' => [ColumnTypeFamily::UNKNOWN, 'bit varying(4)', 'pg_catalog."varbit"(CAST(v AS VARBIT), 4, false)'];
        yield 'VARBIT(n)' => [ColumnTypeFamily::UNKNOWN, 'VARBIT(3)', 'pg_catalog."varbit"(CAST(v AS VARBIT), 3, false)'];
        yield 'BOOLEAN' => [ColumnTypeFamily::BOOLEAN, 'bool', '((v) AND TRUE)'];
        yield 'VARCHAR without a length' => [ColumnTypeFamily::STRING, 'VARCHAR', 'CAST(v AS VARCHAR)'];
        yield 'BPCHAR without a length' => [ColumnTypeFamily::STRING, 'bpchar', 'CAST(v AS BPCHAR)'];
        yield 'NUMERIC(p,s)' => [ColumnTypeFamily::DECIMAL, 'numeric(6,2)', 'CAST(v AS NUMERIC(6,2))'];
        yield 'an array of VARCHAR(n)' => [ColumnTypeFamily::STRING, 'VARCHAR(3)[]', 'CAST(v AS VARCHAR(3)[])'];
        yield 'an array of BOOLEAN' => [ColumnTypeFamily::BOOLEAN, 'BOOLEAN[]', 'CAST(v AS BOOLEAN[])'];
    }

    #[DataProvider('providerTypes')]
    public function testRenderConvertsAsAnAssignmentConverts(ColumnTypeFamily $family, string $nativeType, string $expected): void
    {
        self::assertSame($expected, (new AssignmentCast())->render('v', new ColumnDeclaration($family, $nativeType)));
    }

    public function testRenderCastsABooleanReadFromTextLiteralsExplicitly(): void
    {
        self::assertSame('CAST(v AS BOOLEAN)', (new AssignmentCast())->render('v', new ColumnDeclaration(ColumnTypeFamily::BOOLEAN, 'BOOLEAN'), true));
        self::assertSame('pg_catalog."varchar"(CAST(v AS VARCHAR), 9, false)', (new AssignmentCast())->render('v', new ColumnDeclaration(ColumnTypeFamily::STRING, 'VARCHAR(5)'), true));
    }
}
