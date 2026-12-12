<?php

declare(strict_types=1);

namespace Tests\Unit\Compatibility;

use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunTestsInSeparateProcesses;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Rewrite\QueryKind;

#[CoversNothing]
#[RunTestsInSeparateProcesses]
#[PreserveGlobalState(false)]
final class ClassAliasesTest extends TestCase
{
    public function testFormerGuardNameStillClassifiesSql(): void
    {
        $guard = new \ZtdQuery\Platform\Postgres\PgSqlQueryGuard();

        self::assertSame(QueryKind::READ, $guard->classify('SELECT id FROM users'));
    }

    public function testFormerParameterTypeAcceptsTheNewQuoterBeforeTheFormerNameIsUsed(): void
    {
        $quoter = new PgSqlIdentifierQuoter();
        $accept = static fn (\ZtdQuery\Platform\Postgres\PgSqlIdentifierQuoter $value): \ZtdQuery\Platform\Postgres\PgSqlIdentifierQuoter => $value;

        self::assertSame($quoter, $accept($quoter));
        self::assertSame('"a""b"', $accept($quoter)->quote('a"b'));
    }

    public function testNewParameterTypeAcceptsTheFormerQuoterBeforeTheNewNameIsUsed(): void
    {
        $quoter = new \ZtdQuery\Platform\Postgres\PgSqlIdentifierQuoter();
        $accept = static fn (PgSqlIdentifierQuoter $value): PgSqlIdentifierQuoter => $value;

        self::assertSame($quoter, $accept($quoter));
        self::assertSame('"a""b"', $accept($quoter)->quote('a"b'));
    }
}
