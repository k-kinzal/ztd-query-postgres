<?php

declare(strict_types=1);

namespace Tests\Unit;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\ItemsSession;
use ZtdQuery\Config\ZtdConfig;
use ZtdQuery\Connection\ConnectionInterface;
use ZtdQuery\Connection\StatementInterface;
use ZtdQuery\Platform\Postgres\Connection\Copy\PgSqlCopySupport;
use ZtdQuery\Platform\Postgres\Connection\Parameter\PgSqlPdoParameterBindingCompiler;
use ZtdQuery\Platform\Postgres\Connection\Result\PgSqlPdoResultColumnTypeResolver;
use ZtdQuery\Platform\Postgres\PgSqlPlatform;
use ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard;
use ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter;
use ZtdQuery\Platform\Postgres\Schema\Partition\PgSqlPartitionReflector;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaReflector;
use ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter;
use ZtdQuery\Platform\Postgres\Sql\Value\PgSqlCastRenderer;
use ZtdQuery\Rewrite\QueryKind;

#[CoversClass(PgSqlPlatform::class)]
#[UsesClass(PgSqlSchemaParser::class)]
#[UsesClass(PgSqlPartitionReflector::class)]
#[UsesClass(PgSqlQueryGuard::class)]
#[UsesClass(PgSqlRewriter::class)]
#[UsesClass(PgSqlSchemaReflector::class)]
#[UsesClass(PgSqlCastRenderer::class)]
#[UsesClass(PgSqlCopySupport::class)]
#[UsesClass(PgSqlPdoParameterBindingCompiler::class)]
#[UsesClass(PgSqlPdoResultColumnTypeResolver::class)]
#[UsesClass(PgSqlIdentifierQuoter::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\PgSqlColumnTypeMapper::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Conflict\PgSqlConflictTarget::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Value\PgSqlValueRenderer::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\View\PgSqlViewDefinitionParser::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Rewrite\GeneratedColumn\PgSqlGeneratedColumnProjector::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Rewrite\Partition\PgSqlPartitionPredicateRenderer::class)]
#[CoversClass(\ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaInitializer::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Connection\Copy\TargetColumns::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Connection\Copy\TargetSql::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Connection\Copy\TextFields::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Conflict\ColumnSet::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Transaction\PgSqlTransactionStatementParser::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Catalog\PartitionKeys::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Catalog\TableQueries::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Column\ColumnDefinitionSql::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Column\NativeTypeSql::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\ForeignKeyRow::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\ForeignKeys::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\IndexDefinitions::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\IndexRows::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\PrimaryColumns::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Schema\Reflection\Key\UniqueIndexes::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Rewrite\Partition\StorageTable::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Rewrite\Context\TableContext::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Rewrite\StatementRewriter::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Value\CastTypeMapper::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Value\BinaryStream::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Value\LiteralText::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlNotNullRequirement::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy::class)]
final class PgSqlPlatformTest extends TestCase
{
    public function testReflectSchemaRegistersReflectedPartitionMetadata(): void
    {
        $tables = self::createStub(StatementInterface::class);
        $tables->method('fetchAll')->willReturn([['table_name' => 'logs'], ['table_name' => 'logs_2024']]);
        $columns = self::createStub(StatementInterface::class);
        $columns->method('fetchAll')->willReturn([['column_name' => 'id', 'data_type' => 'integer', 'character_maximum_length' => null, 'numeric_precision' => 32, 'numeric_scale' => 0, 'is_nullable' => 'NO', 'column_default' => null, 'udt_name' => 'int4'], ['column_name' => 'log_date', 'data_type' => 'date', 'character_maximum_length' => null, 'numeric_precision' => null, 'numeric_scale' => null, 'is_nullable' => 'NO', 'column_default' => null, 'udt_name' => 'date']]);
        $primaryKey = self::createStub(StatementInterface::class);
        $primaryKey->method('fetchAll')->willReturn([['column_name' => 'id'], ['column_name' => 'log_date']]);
        $empty = self::createStub(StatementInterface::class);
        $empty->method('fetchAll')->willReturn([]);
        $partitionKeys = self::createStub(StatementInterface::class);
        $partitionKeys->method('fetchAll')->willReturn([['table_name' => 'logs', 'partition_key' => 'RANGE (log_date)']]);
        $relations = self::createStub(StatementInterface::class);
        $relations->method('fetchAll')->willReturn([['child_table' => 'logs_2024', 'parent_table' => 'logs', 'predicate' => "log_date >= '2024-01-01'::date AND log_date < '2025-01-01'::date"]]);
        $connection = self::createStub(ConnectionInterface::class);
        $connection->method('query')->willReturnCallback(static function (string $sql) use ($tables, $columns, $primaryKey, $empty, $partitionKeys, $relations) {
            return match (true) {
                str_contains($sql, 'information_schema.tables') => $tables,
                str_contains($sql, 'information_schema.columns') => $columns,
                str_contains($sql, "constraint_type = 'PRIMARY KEY'") => $primaryKey,
                str_contains($sql, 'SELECT c.relname AS table_name') => $partitionKeys,
                str_contains($sql, 'SELECT child.relname AS child_table') => $relations,
                default => $empty,
            };
        });
        $executor = new \ZtdQuery\QueryExecutor($connection, new PgSqlPlatform(), ZtdConfig::default());
        $sql = $executor->rewrite('SELECT * FROM logs_2024')->sql();
        self::assertStringContainsString('"logs" AS MATERIALIZED', $sql);
        self::assertStringContainsString('"logs_2024" AS MATERIALIZED (SELECT * FROM "logs" WHERE log_date >=', $sql);
        $create = $executor->rewrite("CREATE TABLE logs_2025 PARTITION OF logs FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')");
        self::assertNotNull($create->mutation());
    }
    public function testReflectViewsRegistersReflectedViews(): void
    {
        $empty = self::createStub(StatementInterface::class);
        $empty->method('fetchAll')->willReturn([]);
        $views = self::createStub(StatementInterface::class);
        $views->method('fetchAll')->willReturn([['viewname' => 'active_users', 'definition' => 'SELECT 1 AS id']]);
        $connection = self::createStub(ConnectionInterface::class);
        $connection->method('query')->willReturnCallback(static fn (string $sql): StatementInterface => str_contains($sql, 'pg_views') ? $views : $empty);
        $executor = new \ZtdQuery\QueryExecutor($connection, new PgSqlPlatform(), ZtdConfig::default());
        self::assertSame("WITH \"active_users\" AS MATERIALIZED (SELECT 1 AS id)\nSELECT * FROM active_users", $executor->rewrite('SELECT * FROM active_users')->sql());
    }
    public function testCreateRewriterProvidesIndependentSqlBehavior(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturn($tablesStmt);
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        self::assertTrue($executor->session()->isEnabled());
        self::assertInstanceOf(PgSqlCopySupport::class, $executor->platform()->copySupport());
        self::assertInstanceOf(PgSqlPdoParameterBindingCompiler::class, $executor->platform()->parameterBindingCompiler());
        self::assertInstanceOf(PgSqlPdoResultColumnTypeResolver::class, $executor->platform()->resultColumnTypeResolver());
    }
    public function testCreatedSessionIsEnabledByDefault(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturn($tablesStmt);
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        self::assertTrue($executor->session()->isEnabled());
    }
    public function testCreateWithTablesReflectsSchema(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([['table_name' => 'users']]);
        $columnsStmt = static::createStub(StatementInterface::class);
        $columnsStmt->method('fetchAll')->willReturn([['column_name' => 'id', 'data_type' => 'INTEGER', 'character_maximum_length' => null, 'numeric_precision' => 32, 'numeric_scale' => 0, 'is_nullable' => 'NO', 'column_default' => null, 'udt_name' => 'int4'], ['column_name' => 'name', 'data_type' => 'TEXT', 'character_maximum_length' => null, 'numeric_precision' => null, 'numeric_scale' => null, 'is_nullable' => 'YES', 'column_default' => null, 'udt_name' => 'text']]);
        $pkStmt = static::createStub(StatementInterface::class);
        $pkStmt->method('fetchAll')->willReturn([['column_name' => 'id']]);
        $uniqueStmt = static::createStub(StatementInterface::class);
        $uniqueStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturnCallback(function (string $sql) use ($tablesStmt, $columnsStmt, $pkStmt, $uniqueStmt) {
            if (str_contains($sql, 'information_schema.tables')) {
                return $tablesStmt;
            }
            if (str_contains($sql, 'information_schema.columns')) {
                return $columnsStmt;
            }
            if (str_contains($sql, "constraint_type = 'PRIMARY KEY'")) {
                return $pkStmt;
            }
            if (str_contains($sql, "constraint_type = 'UNIQUE'")) {
                return $uniqueStmt;
            }
            return false;
        });
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        self::assertTrue($executor->session()->isEnabled());
    }
    public function testCreateWithEmptyDatabaseReturnsSession(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $connection->method('query')->willReturn(false);
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        self::assertTrue($executor->session()->isEnabled());
    }
    public function testSessionCanBeEnabledAfterCreation(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturn($tablesStmt);
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        $executor->session()->enable();
        self::assertTrue($executor->session()->isEnabled());
    }
    public function testCreateWithTableRegistersSchemaInSession(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([['table_name' => 'products']]);
        $columnsStmt = static::createStub(StatementInterface::class);
        $columnsStmt->method('fetchAll')->willReturn([['column_name' => 'id', 'data_type' => 'INTEGER', 'character_maximum_length' => null, 'numeric_precision' => 32, 'numeric_scale' => 0, 'is_nullable' => 'NO', 'column_default' => null, 'udt_name' => 'int4'], ['column_name' => 'price', 'data_type' => 'NUMERIC', 'character_maximum_length' => null, 'numeric_precision' => 10, 'numeric_scale' => 2, 'is_nullable' => 'YES', 'column_default' => null, 'udt_name' => 'numeric']]);
        $pkStmt = static::createStub(StatementInterface::class);
        $pkStmt->method('fetchAll')->willReturn([['column_name' => 'id']]);
        $uniqueStmt = static::createStub(StatementInterface::class);
        $uniqueStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturnCallback(function (string $sql) use ($tablesStmt, $columnsStmt, $pkStmt, $uniqueStmt) {
            if (str_contains($sql, 'information_schema.tables')) {
                return $tablesStmt;
            }
            if (str_contains($sql, 'information_schema.columns')) {
                return $columnsStmt;
            }
            if (str_contains($sql, "constraint_type = 'PRIMARY KEY'")) {
                return $pkStmt;
            }
            if (str_contains($sql, "constraint_type = 'UNIQUE'")) {
                return $uniqueStmt;
            }
            return false;
        });
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        $executor->session()->enable();
        $plan = $executor->rewrite('SELECT * FROM products');
        self::assertStringContainsString('"products" AS MATERIALIZED', $plan->sql());
    }
    public function testCreateWithNullParseResultStillWorks(): void
    {
        $connection = static::createStub(ConnectionInterface::class);
        $tablesStmt = static::createStub(StatementInterface::class);
        $tablesStmt->method('fetchAll')->willReturn([['table_name' => 'bad_table']]);
        $columnsStmt = static::createStub(StatementInterface::class);
        $columnsStmt->method('fetchAll')->willReturn([]);
        $connection->method('query')->willReturnCallback(function (string $sql) use ($tablesStmt, $columnsStmt) {
            if (str_contains($sql, 'information_schema.tables')) {
                return $tablesStmt;
            }
            return $columnsStmt;
        });
        $platform = new PgSqlPlatform();
        $executor = new \ZtdQuery\QueryExecutor($connection, $platform, ZtdConfig::default());
        self::assertTrue($executor->session()->isEnabled());
    }
    public function testCreateRegistersReflectedPartialUniqueIndexes(): void
    {
        $tables = self::createStub(StatementInterface::class);
        $tables->method('fetchAll')->willReturn([['table_name' => 'users']]);
        $columns = self::createStub(StatementInterface::class);
        $columns->method('fetchAll')->willReturn([['column_name' => 'id', 'data_type' => 'integer', 'is_nullable' => 'NO', 'udt_name' => 'int4'], ['column_name' => 'email', 'data_type' => 'text', 'is_nullable' => 'NO', 'udt_name' => 'text'], ['column_name' => 'status', 'data_type' => 'text', 'is_nullable' => 'NO', 'udt_name' => 'text']]);
        $primaryKey = self::createStub(StatementInterface::class);
        $primaryKey->method('fetchAll')->willReturn([['column_name' => 'id']]);
        $unique = self::createStub(StatementInterface::class);
        $unique->method('fetchAll')->willReturn([['constraint_name' => 'users_active_email', 'column_name' => 'email', 'predicate' => "status = 'active'"]]);
        $empty = self::createStub(StatementInterface::class);
        $empty->method('fetchAll')->willReturn([]);
        $connection = self::createStub(ConnectionInterface::class);
        $connection->method('query')->willReturnCallback(static function (string $sql) use ($tables, $columns, $primaryKey, $unique, $empty): StatementInterface {
            return match (true) {
                str_contains($sql, 'information_schema.tables') => $tables,
                str_contains($sql, 'information_schema.columns') => $columns,
                str_contains($sql, "constraint_type = 'PRIMARY KEY'") => $primaryKey,
                str_contains($sql, 'pg_catalog.pg_index') => $unique,
                default => $empty,
            };
        });
        $executor = new \ZtdQuery\QueryExecutor($connection, new PgSqlPlatform(), ZtdConfig::default());
        $plan = $executor->rewrite("INSERT INTO users (id, email, status) VALUES (1, 'a@example.com', 'active') " . "ON CONFLICT (email) WHERE status = 'active' " . 'DO UPDATE SET status = EXCLUDED.status');
        self::assertStringContainsString('"__ztd_existing"."email" = "__ztd_incoming"."email"', $plan->sql());
        self::assertStringContainsString('"__ztd_existing"."status" = \'active\'', $plan->sql());
    }

    public function testCopySupportDescribesTheDialect(): void
    {
        self::assertInstanceOf(PgSqlCopySupport::class, (new PgSqlPlatform())->copySupport());
    }

    public function testParameterBindingCompilerDescribesTheDialect(): void
    {
        self::assertInstanceOf(PgSqlPdoParameterBindingCompiler::class, (new PgSqlPlatform())->parameterBindingCompiler());
    }

    public function testResultColumnTypeResolverDescribesTheDialect(): void
    {
        self::assertInstanceOf(PgSqlPdoResultColumnTypeResolver::class, (new PgSqlPlatform())->resultColumnTypeResolver());
    }

    /**
     * @return iterable<string, array{0: string, 1: QueryKind, 2?: string}>
     */
    public static function providerStatementsReadAsTextBefore(): iterable
    {
        yield '#459 TABLE statement' => ['TABLE items', QueryKind::READ];
        yield 'TABLE ONLY statement' => ['TABLE ONLY items', QueryKind::READ];
        yield 'TABLE statement in a derived table' => ['SELECT * FROM (TABLE items) AS t', QueryKind::READ];
        yield 'standalone VALUES' => ["VALUES (1, 'a')", QueryKind::READ, "VALUES (1, 'a')"];
        yield 'unquoted table name folded to lower case' => ['SELECT * FROM ITEMS', QueryKind::READ];
        yield 'WITH inside a subquery' => ['SELECT * FROM items WHERE EXISTS (WITH c AS (SELECT 1) SELECT * FROM c)', QueryKind::READ];
        yield 'INSERT with a dollar-quoted value holding a row separator' => ['INSERT INTO items (id, label) VALUES (4, $$a), (b$$)', QueryKind::WRITE_SIMULATED];
        yield 'upsert reading the target through its alias' => ["INSERT INTO items AS t VALUES (1, 1, 'dup') ON CONFLICT (id) DO UPDATE SET label = t.label || '!'", QueryKind::WRITE_SIMULATED];
        yield 'UPDATE to DEFAULT' => ['UPDATE items SET value = DEFAULT WHERE id = 1', QueryKind::WRITE_SIMULATED];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('providerStatementsReadAsTextBefore')]
    public function testCreateRewriterRewritesTheStatementAgainstTheSession(string $sql, QueryKind $kind, string $reads = 'first'): void
    {
        $plan = ItemsSession::rewriter()->rewrite($sql);

        self::assertSame($kind, $plan->kind());
        self::assertStringContainsString($reads, $plan->sql());
    }

    public function testCreateRewriterRefusesAnUpdateOfAnUnknownColumn(): void
    {
        $this->expectException(\ZtdQuery\Exception\InvalidStatementException::class);

        ItemsSession::rewriter()->rewrite('UPDATE items SET nope = 1');
    }
}
