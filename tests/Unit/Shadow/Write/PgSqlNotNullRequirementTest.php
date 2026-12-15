<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Write;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Exception\NotNullViolationException;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlNotNullRequirement;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Shadow\Write\ProposedRow;

#[CoversClass(PgSqlNotNullRequirement::class)]
#[UsesClass(TableDefinition::class)]
#[UsesClass(ProposedRow::class)]
#[UsesClass(NotNullViolationException::class)]
final class PgSqlNotNullRequirementTest extends TestCase
{
    public function testRefusalRefusesANullWhereverItComesFrom(): void
    {
        $requirement = new PgSqlNotNullRequirement(new TableDefinition(['id', 'n'], [], ['id'], ['n'], []), 't', 'SQL');

        self::assertSame(
            ['n', 'n'],
            [$requirement->refusal(new ProposedRow(['id' => 1, 'n' => null]))?->getColumnName(), $requirement->refusal(ProposedRow::omitting(['id' => 1, 'n' => null], ['n']))?->getColumnName()],
        );
    }

    public function testRefusalTakesTheNotNullColumnsInTheOrderTheTableDeclaresThem(): void
    {
        $requirement = new PgSqlNotNullRequirement(new TableDefinition(['a', 'b'], [], [], ['b', 'a'], []), 't', 'SQL');

        self::assertSame('b', $requirement->refusal(new ProposedRow(['a' => null, 'b' => null]))?->getColumnName());
    }

    public function testRefusalIsNullForARowWithoutANullInANotNullColumn(): void
    {
        $requirement = new PgSqlNotNullRequirement(new TableDefinition(['a', 'b'], [], [], ['a'], []), 't', 'SQL');

        self::assertSame([null, null], [$requirement->refusal(new ProposedRow(['a' => 1, 'b' => null])), $requirement->refusal(new ProposedRow(['b' => 1]))]);
    }
}
