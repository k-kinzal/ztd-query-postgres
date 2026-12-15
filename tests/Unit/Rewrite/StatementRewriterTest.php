<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\InsertClause;
use SqlSemantics\Clause\MergeClause;
use Tests\Fake\AnalyzedSql;
use Tests\Fake\SeededRewriter;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\IdentityColumns;
use ZtdQuery\Platform\Postgres\Rewrite\StatementRewriter;
use ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Rewrite\AffectedRowsMode;
use ZtdQuery\Rewrite\QueryKind;
use ZtdQuery\Shadow\Mutation\Row\UpdateMutation;
use ZtdQuery\Shadow\Mutation\Table\CreateTableAsSelectMutation;
use ZtdQuery\Shadow\Mutation\Table\SynchronizeMutation;
use ZtdQuery\Shadow\Mutation\Table\TruncateMutation;

#[CoversClass(StatementRewriter::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlNotNullRequirement::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Shadow\Write\PgSqlWritePolicy::class)]
final class StatementRewriterTest extends TestCase
{
    public function testRewriteStatementReadsTheShadowRows(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $plan = $rewriter->rewriteStatement('SELECT id FROM users WHERE id > 0', 'SELECT id FROM users WHERE id > 0');

        self::assertSame(QueryKind::READ, $plan->kind());
        self::assertSame(SeededRewriter::shadow() . "\nSELECT id FROM users WHERE id > 0", $plan->sql());
        self::assertNull($plan->mutation());
    }

    public function testRewriteStatementSimulatesWritesWithoutApplyingThem(): void
    {
        [$rewriter, , $store] = SeededRewriter::withUsers();

        $plan = $rewriter->rewriteStatement('UPDATE users SET id = id + 1', 'UPDATE users SET id = id + 1');

        self::assertSame(QueryKind::WRITE_SIMULATED, $plan->kind());
        self::assertInstanceOf(UpdateMutation::class, $plan->mutation());
        self::assertSame([['id' => 7, 'name' => 'Ada']], $store->get('users'));
    }

    public function testRewriteStatementRejectsUnknownReadSources(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $this->expectException(UnknownSchemaException::class);

        $rewriter->rewriteStatement('SELECT * FROM missing', 'SELECT * FROM missing');
    }

    public function testRewriteStatementRejectsWritesTheDatabaseWouldReject(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessage('Column "nope" of relation "users" does not exist');

        $rewriter->rewriteStatement('UPDATE users SET nope = 1', 'UPDATE users SET nope = 1');
    }

    public function testRewriteStatementRunsExplainAsWritten(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $plan = $rewriter->rewriteStatement('EXPLAIN SELECT 1', 'EXPLAIN SELECT 1');

        self::assertSame(QueryKind::READ, $plan->kind());
        self::assertSame('EXPLAIN SELECT 1', $plan->sql());
    }

    public function testRewriteStatementRefusesAStatementItCannotAnalyze(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage('Cannot analyze');

        $rewriter->rewriteStatement('SELEC 1', 'SELEC 1');
    }

    public function testReadReturnsSqlReadingTheShadowRows(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        $sql = $rewriter->read(AnalyzedSql::onUsers('SELECT public.users.id FROM public.users'));

        self::assertSame(SeededRewriter::shadow() . "\nSELECT users.id FROM users", $sql);
    }

    public function testWriteReturnsTheRowsAnUpdateWouldWrite(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'UPDATE users SET id = id + 1 RETURNING id';

        $plan = $rewriter->write(AnalyzedSql::onUsers($sql), $sql);

        self::assertSame(QueryKind::WRITE_SIMULATED, $plan->kind());
        self::assertNotNull($plan->returningProjection());
        self::assertSame(AffectedRowsMode::Matched, $plan->affectedRowsMode());
        self::assertSame(SeededRewriter::shadow() . "\n" . 'SELECT CAST(id + 1 AS INTEGER) AS "id", "users"."name", "users"."id" AS "__ztd_original_id" FROM "users"', $plan->sql());
    }

    public function testWriteRefusesADataModifyingWith(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'WITH d AS (DELETE FROM users RETURNING id) UPDATE users SET name = \'x\' WHERE id IN (SELECT id FROM d)';

        $this->expectException(UnsupportedSqlException::class);

        $rewriter->write(AnalyzedSql::onUsers($sql), $sql);
    }

    public function testInsertProjectsTheInsertedRow(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = "INSERT INTO users VALUES (8, 'Bo')";
        $statement = AnalyzedSql::onUsers($sql);
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        [$relations, , $source] = $rewriter->shadowed($statement);

        $select = $rewriter->insert($statement, $insert, $relations, $source, $sql);

        self::assertSame('SELECT CAST(8 AS INTEGER) AS "id", CAST(\'Bo\' AS TEXT) AS "name"', $select->select);
    }

    public function testWriteRefusesAValueForAGeneratedAlwaysIdentityColumn(): void
    {
        [$rewriter, $registry] = SeededRewriter::withUsers();
        $registry->register('numbered', (new PgSqlSchemaParser())->parse('CREATE TABLE numbered (id INT GENERATED ALWAYS AS IDENTITY, name TEXT)') ?? self::fail());
        $sql = "INSERT INTO numbered (id, name) VALUES (10, 'a')";

        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessage('cannot insert a non-DEFAULT value into column "id"');

        $rewriter->write(AnalyzedSql::against($sql, $registry), $sql);
    }

    public function testWriteAcceptsAValueForAGeneratedAlwaysIdentityColumnItOverrides(): void
    {
        [$rewriter, $registry] = SeededRewriter::withUsers();
        $registry->register('numbered', (new PgSqlSchemaParser())->parse('CREATE TABLE numbered (id INT GENERATED ALWAYS AS IDENTITY, name TEXT)') ?? self::fail());
        $sql = "INSERT INTO numbered (id, name) OVERRIDING SYSTEM VALUE VALUES (10, 'a')";

        self::assertSame(QueryKind::WRITE_SIMULATED, $rewriter->write(AnalyzedSql::against($sql, $registry), $sql)->kind());
    }

    public function testInsertDropsTheIdentityValuesOverridingUserValueWrites(): void
    {
        [$rewriter, $registry] = SeededRewriter::withUsers();
        $definition = (new PgSqlSchemaParser())->parse('CREATE TABLE numbered (id INT GENERATED ALWAYS AS IDENTITY, name TEXT)') ?? self::fail();
        $registry->register('numbered', $definition);
        $sql = "INSERT INTO numbered (id, name) OVERRIDING USER VALUE VALUES (10, 'a')";
        $statement = AnalyzedSql::against($sql, $registry);
        $insert = $statement->writeClauses()[0];
        self::assertInstanceOf(InsertClause::class, $insert);
        [$relations, , $source] = $rewriter->shadowed($statement);

        $select = $rewriter->insert($statement, $insert, $relations, $source, $sql, IdentityColumns::of($definition));

        self::assertSame('SELECT CAST(1 AS INTEGER) AS "id", CAST(\'a\' AS TEXT) AS "name"', $select->select);
    }

    public function testSchemaChangeReadsTheRowsOfCreateTableAsSelect(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'CREATE TABLE copy AS SELECT id FROM users';

        $plan = $rewriter->schemaChange(AnalyzedSql::onUsers($sql), $sql, $sql);

        self::assertSame(QueryKind::DDL_SIMULATED, $plan->kind());
        self::assertInstanceOf(CreateTableAsSelectMutation::class, $plan->mutation());
        self::assertSame(SeededRewriter::shadow() . "\nSELECT id FROM users", $plan->sql());
    }

    public function testSchemaChangeRefusesAlterTable(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'ALTER TABLE users ADD COLUMN age INTEGER';

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage('ALTER TABLE');

        $rewriter->schemaChange(AnalyzedSql::onUsers($sql), $sql, $sql);
    }

    public function testShadowedEditsTheSourceToReadTheShadow(): void
    {
        [$rewriter] = SeededRewriter::withUsers();

        [$relations, $shadowed] = $rewriter->shadowed(AnalyzedSql::onUsers('SELECT public.users.id FROM public.users'));

        self::assertTrue($relations->has('users'));
        self::assertSame([], $shadowed->declaredNames());
        self::assertSame('SELECT users.id FROM users', $shadowed->read([]));
    }

    public function testMergeSelectsTheRowsAMergeLeavesInItsTarget(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = "MERGE INTO users t USING (SELECT 7 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = 'Bo'";
        $statement = AnalyzedSql::onUsers($sql);
        $merge = $statement->writeClauses()[0];
        self::assertInstanceOf(MergeClause::class, $merge);
        [$relations, , $source] = $rewriter->shadowed($statement);

        $select = $rewriter->merge($merge, $relations, $source, new StatementTokens($statement), $sql);

        self::assertStringContainsString('CAST(\'Bo\' AS TEXT) AS "name" FROM "users" AS "t" JOIN (SELECT 7 AS id) s ON (t.id = s.id)', $select->select);
    }

    public function testMergeIsPlannedAsASynchronizationCountingChangedRows(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = "MERGE INTO users t USING (SELECT 7 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = 'Bo'";

        $plan = $rewriter->write(AnalyzedSql::onUsers($sql), $sql);

        self::assertInstanceOf(SynchronizeMutation::class, $plan->mutation());
        self::assertSame(AffectedRowsMode::Changed, $plan->affectedRowsMode());
    }

    public function testTruncateEmptiesTheTableWithoutReadingRows(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'TRUNCATE users';

        $plan = $rewriter->truncate(AnalyzedSql::onUsers($sql), $sql);

        self::assertSame('SELECT 1 WHERE FALSE', $plan->sql());
        self::assertInstanceOf(TruncateMutation::class, $plan->mutation());
    }

    public function testWriteClauseRefusesWhereCurrentOf(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $sql = 'DELETE FROM users WHERE CURRENT OF c';
        $statement = AnalyzedSql::onUsers($sql);

        $this->expectException(UnsupportedSqlException::class);
        $this->expectExceptionMessage('WHERE CURRENT OF');

        $rewriter->writeClause($statement, new StatementTokens($statement), $sql);
    }

    public function testShadowCtesRendersTheShadowOfTheSessionRows(): void
    {
        [$rewriter] = SeededRewriter::withUsers();
        $statement = AnalyzedSql::onUsers('SELECT * FROM users');
        [$relations] = $rewriter->shadowed($statement);

        self::assertSame([substr(SeededRewriter::shadow(), strlen('WITH '))], $rewriter->shadowCtes($relations)->for($statement));
    }
}
