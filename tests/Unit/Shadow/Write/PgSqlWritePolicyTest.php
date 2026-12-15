<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Write;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Exception\NotNullViolationException;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlNotNullRequirement;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlRowCounting;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Shadow\Write\ProposedRow;

#[CoversClass(PgSqlWritePolicy::class)]
#[UsesClass(PgSqlNotNullRequirement::class)]
#[UsesClass(PgSqlRowCounting::class)]
#[UsesClass(TableDefinition::class)]
#[UsesClass(ProposedRow::class)]
#[UsesClass(NotNullViolationException::class)]
final class PgSqlWritePolicyTest extends TestCase
{
    public function testOfRefusesANullInANotNullColumnAndCountsAsPostgreSqlDoes(): void
    {
        $policy = PgSqlWritePolicy::of('t', new TableDefinition(['id', 'n'], [], ['id'], ['n'], []), 'SQL');
        self::assertNotNull($policy);

        self::assertInstanceOf(NotNullViolationException::class, $policy->refusal(new ProposedRow(['id' => 1, 'n' => null])));
        self::assertInstanceOf(PgSqlRowCounting::class, $policy->counting());
    }

    public function testOfIsNullForATableTheSessionDoesNotKnow(): void
    {
        self::assertNull(PgSqlWritePolicy::of('t', null, 'SQL'));
    }

    public function testRefusalIsNullWhenEveryRequirementIsKept(): void
    {
        $policy = new PgSqlWritePolicy([new PgSqlNotNullRequirement(new TableDefinition(['id', 'n'], [], ['id'], ['n'], []), 't', 'SQL')], new PgSqlRowCounting());

        self::assertNull($policy->refusal(new ProposedRow(['id' => 1, 'n' => 'a'])));
    }

    public function testCountingIsTheCountingItComposes(): void
    {
        $counting = new PgSqlRowCounting();

        self::assertSame($counting, (new PgSqlWritePolicy([], $counting))->counting());
    }
}
