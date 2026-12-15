<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Resolution;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\InsertClause;
use Tests\Fake\AnalyzedSql;
use Tests\Fake\Projections;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\InsertMutationResolver;
use ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy;
use ZtdQuery\Schema\Key\CandidateKeySet;
use ZtdQuery\Shadow\Mutation\Row\InsertMutation;
use ZtdQuery\Shadow\Mutation\UpsertMutation;

#[CoversClass(InsertMutationResolver::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlNotNullRequirement::class)]
#[UsesClass(PgSqlWritePolicy::class)]
final class InsertMutationResolverTest extends TestCase
{
    public function testResolveInsertResolvesInsertsAndUpserts(): void
    {
        $resolver = new InsertMutationResolver(AnalyzedSql::users());
        $resolve = static function (string $sql) use ($resolver): object {
            $statement = AnalyzedSql::onUsers($sql);
            $insert = $statement->writeClauses()[0];
            self::assertInstanceOf(InsertClause::class, $insert);

            return $resolver->resolveInsert($statement, $insert, $sql);
        };

        self::assertInstanceOf(InsertMutation::class, $resolve("INSERT INTO users VALUES (1, 'a')"));
        self::assertInstanceOf(InsertMutation::class, $resolve("INSERT INTO users VALUES (1, 'a') ON CONFLICT DO NOTHING"));
        self::assertInstanceOf(UpsertMutation::class, $resolve("INSERT INTO users VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = lower(excluded.name)"));
    }

    public function testAssignmentsReadsTheColumnsAndValuesOfDoUpdate(): void
    {
        [$expressions, $insert, $statement] = Projections::upsert("name = 'x', id = DEFAULT");

        [$columns, $values, $sqlValues] = (new InsertMutationResolver(AnalyzedSql::users()))->assignments($insert->upsert ?? self::fail(), $expressions, true, $statement->toString());

        self::assertSame(['name', 'id'], $columns);
        self::assertSame(['name'], array_keys($values));
        self::assertSame(['name' => "'x'", 'id' => 'DEFAULT'], $sqlValues);
    }

    public function testAssignmentsRefusesAValueZtdCannotEvaluateAlone(): void
    {
        [$expressions, $insert, $statement] = Projections::upsert('name = lower(excluded.name)');

        $this->expectException(UnsupportedSqlException::class);

        (new InsertMutationResolver(AnalyzedSql::users()))->assignments($insert->upsert ?? self::fail(), $expressions, false, $statement->toString());
    }

    public function testConflictKeysResolvesTheConflictTarget(): void
    {
        $sql = "INSERT INTO users VALUES (1, 'a') ON CONFLICT (id) DO NOTHING";
        $statement = AnalyzedSql::onUsers($sql);
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);

        [$keys, $predicate] = (new InsertMutationResolver(AnalyzedSql::users()))->conflictKeys($statement, $insert, $sql);

        self::assertSame([['id']], array_values($keys?->keys() ?? []));
        self::assertNull($predicate);
    }

    public function testResolveInsertChecksEveryRowAConflictTargetDoesNotIgnore(): void
    {
        $sql = "INSERT INTO users VALUES (1, 'a') ON CONFLICT (id) DO NOTHING";
        $statement = AnalyzedSql::onUsers($sql);
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        $definition = AnalyzedSql::users()->get('users');
        self::assertNotNull($definition);

        self::assertEquals(
            new InsertMutation('users', $definition->primaryKeys, true, $definition, $sql, true, new CandidateKeySet(['PRIMARY' => ['id']]), policy: PgSqlWritePolicy::of('users', $definition, $sql)),
            (new InsertMutationResolver(AnalyzedSql::users()))->resolveInsert($statement, $insert, $sql),
        );
    }
}
