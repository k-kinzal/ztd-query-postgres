<?php

declare(strict_types=1);

namespace Tests\Unit\Schema\Create;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Schema\Create\CheckConstraints;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\CheckConstraint;

#[CoversClass(CheckConstraints::class)]
#[UsesClass(CheckConstraint::class)]
final class CheckConstraintsTest extends TestCase
{
    public function testOfNamesTheUnnamedConstraintsAsPostgreSqlDoes(): void
    {
        $sql = 'CREATE TABLE t (a INT CHECK (a > 0), c INT, CONSTRAINT t_check CHECK (c > 0), b INT CHECK (b > a), CHECK (c::text <> \'x\'), CHECK (abs(c) < 9), CHECK (a < b))';

        $checks = (new CheckConstraints())->of(AnalyzedSql::declaration($sql), AnalyzedSql::statement($sql));

        self::assertSame(
            ['t_a_check', 't_check', 't_check1', 't_c_check', 't_c_check1', 't_check2'],
            array_map(static fn (CheckConstraint $check): ?string => $check->name, $checks),
        );
    }

    public function testColumnsAnswersTheColumnsOfTheTableAConditionNames(): void
    {
        $sql = 'CREATE TABLE t (a INT, b INT, CHECK (a::numeric > t.b AND lower(b::text) <> \'x\' AND a > 0))';
        $declaration = AnalyzedSql::declaration($sql);

        $columns = (new CheckConstraints())->columns(new StatementTokens(AnalyzedSql::statement($sql)), $declaration->checkConstraints[0], ['a', 'b']);

        self::assertSame(['a', 'b'], $columns);
    }

    public function testChosenNameAddsANumberToTheLabelUntilTheNameIsFree(): void
    {
        self::assertSame('t_a_check', CheckConstraints::chosenName('t', 'a', []));
        self::assertSame('t_check2', CheckConstraints::chosenName('t', null, ['t_check' => true, 't_check1' => true]));
    }

    public function testObjectNameCutsTheLongerPartUntilTheNameFits(): void
    {
        $name = CheckConstraints::objectName(str_repeat('t', 60), 'col', 'check');

        self::assertSame(str_repeat('t', 53) . '_col_check', $name);
        self::assertSame(CheckConstraints::NAME_LENGTH, strlen($name));
        self::assertSame('t_check', CheckConstraints::objectName('t', null, 'check'));
    }

    public function testOfAvoidsOnlyTheNamesDeclaredBeforeAConstraint(): void
    {
        $sql = 'CREATE TABLE t (a INT CHECK (a > 0), CONSTRAINT t_a_check CHECK (a < 9))';

        $checks = (new CheckConstraints())->of(AnalyzedSql::declaration($sql), AnalyzedSql::statement($sql));

        self::assertSame(['t_a_check', 't_a_check'], array_map(static fn (CheckConstraint $check): ?string => $check->name, $checks));
    }
}
