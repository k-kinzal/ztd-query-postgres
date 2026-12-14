<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Resolution;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Shadow\Mutation\Table\MultiDropTableMutation;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\TableMutationResolver;
use ZtdQuery\Schema\Key\IdentityGeneration;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Shadow\Mutation\Table\CreateTableAsSelectMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableLikeMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableMutation;
use ZtdQuery\Shadow\Mutation\Table\DropTableMutation;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(TableMutationResolver::class)]
#[\PHPUnit\Framework\Attributes\UsesClass(\ZtdQuery\Schema\CheckConstraint::class)]
#[\PHPUnit\Framework\Attributes\UsesClass(\ZtdQuery\Platform\Postgres\Schema\Create\CheckConstraints::class)]
#[\PHPUnit\Framework\Attributes\UsesClass(\ZtdQuery\Exception\TableAlreadyExistsException::class)]
final class TableMutationResolverTest extends TestCase
{
    public function testResolveCreateTableReadsEachFormOfCreateTable(): void
    {
        $resolver = new TableMutationResolver(AnalyzedSql::users(), new PgSqlSchemaParser());
        $create = static function (string $sql) use ($resolver): object {
            $statement = AnalyzedSql::onUsers($sql);

            return $resolver->resolveCreateTable($statement, $statement->schemaEffects()[0], $sql);
        };

        self::assertInstanceOf(CreateTableMutation::class, $create('CREATE TABLE t (id INT)'));
        self::assertInstanceOf(CreateTableLikeMutation::class, $create('CREATE TABLE t (LIKE users)'));
        self::assertInstanceOf(CreateTableAsSelectMutation::class, $create('CREATE TABLE t AS SELECT id FROM users'));

        $this->expectException(\ZtdQuery\Exception\TableAlreadyExistsException::class);
        $this->expectExceptionMessage("Table 'users' already exists.");
        $create('CREATE TABLE users (id INT)');
    }

    public function testResolveCreateTableRefusesTwoChecksSharingAName(): void
    {
        $sql = 'CREATE TABLE t (a INT CHECK (a > 0), CONSTRAINT t_a_check CHECK (a < 9))';
        $statement = AnalyzedSql::onUsers($sql);

        $this->expectException(\ZtdQuery\Exception\InvalidStatementException::class);
        $this->expectExceptionMessage('check constraint "t_a_check" already exists');

        (new TableMutationResolver(AnalyzedSql::users(), new PgSqlSchemaParser()))->resolveCreateTable($statement, $statement->schemaEffects()[0], $sql);
    }

    public function testResolveCreateTableLikeCopiesTheChecksOnlyWhenAskedTo(): void
    {
        $registry = AnalyzedSql::users();
        $registry->register('stock', (new PgSqlSchemaParser())->parse('CREATE TABLE stock (qty INT CHECK (qty >= 0))') ?? self::fail());
        $resolver = new TableMutationResolver($registry, new PgSqlSchemaParser());
        $create = static function (string $sql) use ($resolver, $registry): void {
            $statement = AnalyzedSql::against($sql, $registry);
            $resolver->resolveCreateTable($statement, $statement->schemaEffects()[0], $sql)->apply(new ShadowStore(), []);
        };

        $create('CREATE TABLE plain (LIKE stock)');
        $create('CREATE TABLE kept (LIKE stock INCLUDING CONSTRAINTS)');

        self::assertSame([], $registry->get('plain')?->checkConstraints);
        self::assertSame('stock_qty_check', $registry->get('kept')?->checkConstraints[0]->name);
    }

    public function testCopiesConstraintsFollowsTheLastOptionNamingThem(): void
    {
        $resolver = new TableMutationResolver(new TableDefinitionRegistry(), new PgSqlSchemaParser());

        self::assertFalse($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users)')));
        self::assertTrue($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING CONSTRAINTS)')));
        self::assertTrue($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL)')));
        self::assertFalse($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL EXCLUDING CONSTRAINTS)')));
        self::assertTrue($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING DEFAULTS INCLUDING CONSTRAINTS EXCLUDING INDEXES)')));
        self::assertFalse($resolver->copiesConstraints(AnalyzedSql::onUsers('CREATE TABLE t (id INT)')));
    }

    public function testCopiesIdentityFollowsTheLastOptionNamingIt(): void
    {
        $resolver = new TableMutationResolver(new TableDefinitionRegistry(), new PgSqlSchemaParser());

        self::assertFalse($resolver->copiesIdentity(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users)')));
        self::assertTrue($resolver->copiesIdentity(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING IDENTITY)')));
        self::assertTrue($resolver->copiesIdentity(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL)')));
        self::assertFalse($resolver->copiesIdentity(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL EXCLUDING IDENTITY)')));
        self::assertFalse($resolver->copiesIdentity(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING CONSTRAINTS)')));
    }

    public function testResolveCreateTableCopiesGeneratedAlwaysOnlyWithIncludingIdentity(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('numbered', (new PgSqlSchemaParser())->parse('CREATE TABLE numbered (id INT GENERATED ALWAYS AS IDENTITY, k INT) PARTITION BY RANGE (k)') ?? self::fail());
        $resolver = new TableMutationResolver($registry, new PgSqlSchemaParser());
        $create = static function (string $sql) use ($resolver, $registry): void {
            $statement = AnalyzedSql::against($sql, $registry);
            $resolver->resolveCreateTable($statement, $statement->schemaEffects()[0], $sql)->apply(new ShadowStore(), []);
        };

        $create('CREATE TABLE plain (LIKE numbered)');
        $create('CREATE TABLE kept (LIKE numbered INCLUDING IDENTITY)');
        $create('CREATE TABLE part PARTITION OF numbered FOR VALUES FROM (0) TO (10)');

        self::assertSame([], $registry->get('plain')?->identityGenerations);
        self::assertSame(['id' => IdentityGeneration::Always], $registry->get('kept')?->identityGenerations);
        self::assertSame([], $registry->get('part')?->identityGenerations);
    }

    public function testLikeCopyKeepsWhatTheOptionsCopy(): void
    {
        $resolver = new TableMutationResolver(new TableDefinitionRegistry(), new PgSqlSchemaParser());
        $source = (new PgSqlSchemaParser())->parse('CREATE TABLE s (id INT GENERATED ALWAYS AS IDENTITY CHECK (id > 0))') ?? self::fail();

        $plain = ($resolver->likeCopy(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users)')))($source);
        $all = ($resolver->likeCopy(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL)')))($source);

        self::assertSame([[], []], [$plain->checkConstraints, $plain->identityGenerations]);
        self::assertSame([$source->checkConstraints, $source->identityGenerations], [$all->checkConstraints, $all->identityGenerations]);
    }

    public function testCopiesFollowsTheLastOptionNamingIt(): void
    {
        $resolver = new TableMutationResolver(new TableDefinitionRegistry(), new PgSqlSchemaParser());

        self::assertTrue($resolver->copies(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users EXCLUDING ALL INCLUDING DEFAULTS)'), 'DEFAULTS'));
        self::assertFalse($resolver->copies(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING DEFAULTS EXCLUDING ALL)'), 'DEFAULTS'));
    }

    public function testResolveDropTableDropsEachTable(): void
    {
        $registry = AnalyzedSql::users();
        $registry->register('logs', (new PgSqlSchemaParser())->parse('CREATE TABLE logs (id INT)') ?? self::fail());
        $resolver = new TableMutationResolver($registry, new PgSqlSchemaParser());

        self::assertInstanceOf(DropTableMutation::class, $resolver->resolveDropTable(AnalyzedSql::drops(AnalyzedSql::onUsers('DROP TABLE users')), 'DROP TABLE users'));
        self::assertInstanceOf(MultiDropTableMutation::class, $resolver->resolveDropTable(AnalyzedSql::drops(AnalyzedSql::against('DROP TABLE users, logs', $registry)), 'DROP TABLE users, logs'));

        $this->expectException(UnknownSchemaException::class);
        $resolver->resolveDropTable(AnalyzedSql::drops(AnalyzedSql::onUsers('DROP TABLE missing')), 'DROP TABLE missing');
    }

    public function testResolveAlterTableRefusesAlterTable(): void
    {
        $statement = AnalyzedSql::onUsers('ALTER TABLE users ADD COLUMN age INT');

        $this->expectException(UnsupportedSqlException::class);

        (new TableMutationResolver(AnalyzedSql::users(), new PgSqlSchemaParser()))->resolveAlterTable($statement->schemaEffects()[0], 'ALTER TABLE users ADD COLUMN age INT');
    }

    public function testLikeSourceNamesTheCopiedTable(): void
    {
        $resolver = new TableMutationResolver(new TableDefinitionRegistry(), new PgSqlSchemaParser());

        self::assertSame('users', $resolver->likeSource(AnalyzedSql::onUsers('CREATE TABLE t (LIKE users INCLUDING ALL)')));
        self::assertNull($resolver->likeSource(AnalyzedSql::onUsers('CREATE TABLE t (id INT)')));
    }

    public function testResolvePartitionDeclaresThePartitionOfItsParent(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('logs', (new PgSqlSchemaParser())->parse('CREATE TABLE logs (id INT, at DATE) PARTITION BY RANGE (at)') ?? self::fail());
        $sql = "CREATE TABLE logs_2024 PARTITION OF logs FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')";
        $resolver = new TableMutationResolver($registry, new PgSqlSchemaParser());

        $mutation = $resolver->resolvePartition(AnalyzedSql::against($sql, $registry), 'logs_2024', 'logs', false, $sql);
        $mutation->apply(new ShadowStore(), []);

        self::assertSame('logs', $registry->get('logs_2024')?->partitionRelation?->parentTable);
    }
}
