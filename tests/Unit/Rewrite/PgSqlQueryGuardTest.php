<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use SqlParser\Parser\Node;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Rewrite\QueryKind;

#[CoversClass(PgSqlQueryGuard::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Conflict\ColumnSet::class)]
#[UsesClass(\ZtdQuery\Platform\Postgres\Sql\Conflict\PgSqlConflictTarget::class)]
final class PgSqlQueryGuardTest extends \PHPUnit\Framework\TestCase
{
    public function testSelectClassifiesAsRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('SELECT * FROM users'));
    }

    public function testInsertClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify("INSERT INTO users (id, name) VALUES (1, 'Alice')"));
    }

    public function testUpdateClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify("UPDATE users SET name = 'Bob' WHERE id = 1"));
    }

    public function testDeleteClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('DELETE FROM users WHERE id = 1'));
    }

    public function testCreateTableClassifiesAsDdlSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)'));
    }

    public function testDropTableClassifiesAsDdlSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('DROP TABLE users'));
    }

    public function testGarbageInputReturnsNull(): void
    {
        self::assertNull((new PgSqlQueryGuard())->classify('NOT VALID SQL %%% @@@'), 'Garbage input should return null if it is not refused');
    }
    public function testMergeClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('MERGE INTO users USING source ON users.id = source.id WHEN MATCHED THEN DELETE'));
    }
    public function testTruncateClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('TRUNCATE TABLE users'));
    }
    public function testAlterTableClassifiesAsDdlSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('ALTER TABLE users ADD COLUMN email TEXT'));
    }
    public function testBeginClassifiesAsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('BEGIN'));
    }
    public function testCommitClassifiesAsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('COMMIT'));
    }
    public function testRollbackClassifiesAsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('ROLLBACK'));
    }
    public function testUnsupportedReturnsNull(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertNull($guard->classify('CREATE DATABASE test'));
    }
    public function testDoBlockClassifiesAsPassthroughRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('DO $$ BEGIN INSERT INTO users VALUES (1); END $$'));
    }
    public function testWithSelectClassifiesAsRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('WITH cte AS (SELECT 1) SELECT * FROM cte'));
    }
    public function testWithInsertClassifiesAsWriteSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('WITH vals AS (SELECT 1 AS id) INSERT INTO users SELECT * FROM vals'));
    }
    public function testGarbageReturnsNull(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertNull($guard->classify('GIBBERISH NONSENSE'));
    }
    public function testCreateTemporaryTableClassifiesAsDdlSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('CREATE TEMPORARY TABLE tmp (id INTEGER)'));
    }
    public function testDropTableIfExistsClassifiesAsDdlSimulated(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('DROP TABLE IF EXISTS users'));
    }
    public function testEmptyStringReturnsNull(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertNull($guard->classify(''));
    }
    public function testSetCommandReturnsNull(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertNull($guard->classify('SET search_path TO public'));
    }
    public function testShowCommandClassifiesAsRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('SHOW server_version'));
    }
    public function testSavepointClassifiesAsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('SAVEPOINT sp1'));
    }
    public function testReleaseSavepointClassifiesAsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('RELEASE SAVEPOINT sp1'));
    }
    public function testNullReturnFromClassifyIsDistinctFromSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        $result = $guard->classify('GRANT ALL ON users TO admin');
        self::assertNull($result);
        self::assertNotSame(QueryKind::SKIPPED, $result);
    }
    public function testClassifiesSafeExplainAndRejectsExecutingWrite(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('EXPLAIN SELECT 1'));
        self::assertSame(QueryKind::READ, $guard->classify('EXPLAIN UPDATE users SET active = FALSE'));
        self::assertSame(QueryKind::READ, $guard->classify('EXPLAIN (ANALYZE TRUE, FORMAT JSON) SELECT 1'));
        self::assertNull($guard->classify('EXPLAIN ANALYZE UPDATE users SET active = FALSE'));
    }
    public function testClassifySelectLowercaseIsRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('select * from users'));
    }
    public function testClassifySetTransactionIsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE'));
    }
    public function testClassifyStartTransactionIsSkipped(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::SKIPPED, $guard->classify('START TRANSACTION'));
    }
    public function testClassifyWithSelectIsRead(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::READ, $guard->classify('WITH cte AS (SELECT 1) SELECT * FROM cte'));
    }
    public function testClassifyWithDeleteIsWrite(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('WITH old AS (SELECT id FROM users) DELETE FROM users WHERE id IN (SELECT id FROM old)'));
    }
    public function testClassifyAlterTableLowercaseIsDdl(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('alter table users add column email text'));
    }
    public function testClassifyDropTableLowercaseIsDdl(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::DDL_SIMULATED, $guard->classify('drop table users'));
    }
    public function testClassifyTruncateLowercaseIsWrite(): void
    {
        $guard = new PgSqlQueryGuard();
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->classify('truncate table users'));
    }

    public function testKindOfClassifiesAnAnalyzedStatement(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertSame(QueryKind::READ, $guard->kindOf(AnalyzedSql::statement('TABLE users')));
        self::assertSame(QueryKind::WRITE_SIMULATED, $guard->kindOf(AnalyzedSql::statement('TRUNCATE users')));
        self::assertNull($guard->kindOf(AnalyzedSql::statement('SELECT 1 INTO copy')));
    }

    public function testSessionKindReadsShowAndSkipsSetTransaction(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertSame(QueryKind::READ, $guard->sessionKind(AnalyzedSql::statementNode('SHOW search_path')));
        self::assertSame(QueryKind::SKIPPED, $guard->sessionKind(AnalyzedSql::statementNode('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE')));
        self::assertNull($guard->sessionKind(AnalyzedSql::statementNode('SET search_path TO app')));
    }

    public function testRunsAsWrittenNamesExplainShowAndDo(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertTrue($guard->runsAsWritten(AnalyzedSql::statement('EXPLAIN SELECT 1')));
        self::assertTrue($guard->runsAsWritten(AnalyzedSql::statement('SHOW search_path')));
        self::assertTrue($guard->runsAsWritten(AnalyzedSql::statement('DO $$BEGIN END$$')));
        self::assertFalse($guard->runsAsWritten(AnalyzedSql::statement('SELECT 1')));
    }

    public function testSelectsIntoFindsAnIntoClause(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertTrue($guard->selectsInto(AnalyzedSql::statement('SELECT 1 INTO copy')));
        self::assertFalse($guard->selectsInto(AnalyzedSql::statement('SELECT 1')));
    }

    public function testExplainsWithoutWritingAllowsPlansAndAnalyzedReadsOnly(): void
    {
        $guard = new PgSqlQueryGuard();
        $explains = static function (string $sql) use ($guard): bool {
            $statement = AnalyzedSql::statement($sql);

            return $guard->explainsWithoutWriting($statement, (new StatementTokens($statement))->statementNode());
        };

        self::assertTrue($explains('EXPLAIN DELETE FROM users'));
        self::assertTrue($explains('EXPLAIN ANALYZE SELECT 1'));
        self::assertTrue($explains('EXPLAIN (ANALYZE false) DELETE FROM users'));
        self::assertFalse($explains('EXPLAIN ANALYZE DELETE FROM users'));
        self::assertFalse($explains('EXPLAIN (ANALYZE) DELETE FROM users'));
    }

    public function testNamesAnalyzeReadsTheAnalyzeOption(): void
    {
        $guard = new PgSqlQueryGuard();
        $options = static fn (string $sql): Node => AnalyzedSql::statement($sql)->tree()->find('utility_option_list')[0];

        self::assertTrue($guard->namesAnalyze($options('EXPLAIN (VERBOSE, ANALYSE on) SELECT 1')));
        self::assertFalse($guard->namesAnalyze($options('EXPLAIN (ANALYZE off) SELECT 1')));
    }

    public function testSetsTransactionRecognizesSetTransactionOnly(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertTrue($guard->setsTransaction(AnalyzedSql::statementNode('SET TRANSACTION READ ONLY')));
        self::assertFalse($guard->setsTransaction(AnalyzedSql::statementNode('SET search_path TO app')));
        self::assertFalse($guard->setsTransaction(AnalyzedSql::statementNode('SHOW search_path')));
    }

    public function testIsTwoPhaseRecognizesPreparedTransactions(): void
    {
        $guard = new PgSqlQueryGuard();

        self::assertTrue($guard->isTwoPhase(AnalyzedSql::statementNode("PREPARE TRANSACTION 'tx'")));
        self::assertTrue($guard->isTwoPhase(AnalyzedSql::statementNode("COMMIT PREPARED 'tx'")));
        self::assertFalse($guard->isTwoPhase(AnalyzedSql::statementNode('COMMIT')));
    }
}
