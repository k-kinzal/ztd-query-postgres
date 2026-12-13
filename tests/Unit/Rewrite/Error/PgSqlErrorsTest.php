<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Error;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\UsesClass;
use PHPUnit\Framework\TestCase;
use SqlParser\Lexer\LexicalException;
use SqlParser\Lexer\Token;
use SqlParser\Parser\SyntaxException;
use ZtdQuery\Exception\ColumnAlreadyExistsException;
use ZtdQuery\Exception\ColumnNotFoundException;
use ZtdQuery\Exception\Constraint\RowAffectedTwiceException;
use ZtdQuery\Exception\Database\DatabaseError;
use ZtdQuery\Exception\DuplicateKeyException;
use ZtdQuery\Exception\ForeignKeyViolationException;
use ZtdQuery\Exception\NotNullViolationException;
use ZtdQuery\Exception\TableAlreadyExistsException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Rewrite\Error\PgSqlErrors;
use ZtdQuery\Schema\Key\ForeignKeyDefinition;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Schema\TableDefinitionRegistry;

#[CoversClass(PgSqlErrors::class)]
#[UsesClass(ColumnAlreadyExistsException::class)]
#[UsesClass(ColumnNotFoundException::class)]
#[UsesClass(DatabaseError::class)]
#[UsesClass(DuplicateKeyException::class)]
#[UsesClass(ForeignKeyViolationException::class)]
#[UsesClass(NotNullViolationException::class)]
#[UsesClass(RowAffectedTwiceException::class)]
#[UsesClass(TableAlreadyExistsException::class)]
#[UsesClass(UnsupportedSqlException::class)]
#[UsesClass(ForeignKeyDefinition::class)]
#[UsesClass(TableDefinition::class)]
#[UsesClass(TableDefinitionRegistry::class)]
#[UsesClass(\ZtdQuery\Schema\Key\CandidateKeySet::class)]
final class PgSqlErrorsTest extends TestCase
{
    public function testRefusalWordsARepeatedPrimaryKeyAsPostgreSqlNamesItsConstraint(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->refusal(new DuplicateKeyException('INSERT', 't', 'PRIMARY', ['id' => 1]));

        self::assertEquals(new DatabaseError('23505', null, 'duplicate key value violates unique constraint "t_pkey"', 'Key (id)=(1) already exists.'), $error);
    }

    public function testRefusalWordsANullWithTheRowThatHoldsIt(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->refusal(new NotNullViolationException('INSERT', 'pa', 'name', ['id' => 2, 'name' => null, 'b' => true]));

        self::assertEquals(new DatabaseError(
            '23502',
            null,
            'null value in column "name" of relation "pa" violates not-null constraint',
            'Failing row contains (2, null, t).',
        ), $error);
    }

    public function testRefusalWordsAnUpsertThatTouchesARowTwiceWithPostgreSqlsHint(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->refusal(new RowAffectedTwiceException('INSERT', 't'));

        self::assertSame('21000', $error?->sqlState);
        self::assertSame('ON CONFLICT DO UPDATE command cannot affect row a second time', $error->message);
        self::assertSame('Ensure that no rows proposed for insertion within the same command have duplicate constrained values.', $error->hint);
    }

    public function testRefusalWordsWhatAlreadyExistsOrDoesNot(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        self::assertEquals(new DatabaseError('42P07', null, 'relation "t" already exists'), $errors->refusal(new TableAlreadyExistsException('CREATE', 't')));
        self::assertEquals(new DatabaseError('42701', null, 'column "c" of relation "t" already exists'), $errors->refusal(new ColumnAlreadyExistsException('ALTER', 't', 'c')));
        self::assertEquals(new DatabaseError('42703', null, 'column "c" of relation "t" does not exist'), $errors->refusal(new ColumnNotFoundException('ALTER', 't', 'c')));
    }

    public function testRefusalLeavesARefusalNoDatabaseReportsUnworded(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        self::assertNull($errors->refusal(new UnsupportedSqlException('LISTEN x')));
    }

    public function testRaisedRefusalIsNullForEveryMessage(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        self::assertNull($errors->raisedRefusal('column "x" does not exist'));
    }

    public function testDuplicateNamesAUniqueConstraintZtdNamedAsPostgreSqlWould(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->duplicate(new DuplicateKeyException('INSERT', 'u', 'unique_0', ['a' => 1, 'b' => 'x']));

        self::assertSame('duplicate key value violates unique constraint "u_a_b_key"', $error->message);
        self::assertSame('Key (a, b)=(1, x) already exists.', $error->detail);
    }

    public function testDuplicateKeepsTheNameOfAConstraintTheTableNames(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->duplicate(new DuplicateKeyException('INSERT', 'u', 'u_email_key', ['email' => 'a']));

        self::assertSame('duplicate key value violates unique constraint "u_email_key"', $error->message);
    }

    public function testDuplicateWordsAKeyAddedOverRowsThatRepeatIt(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->duplicate(new DuplicateKeyException('ALTER', 'c', 'PRIMARY', ['id' => 1], true));

        self::assertEquals(new DatabaseError('23505', null, 'could not create unique index "c_pkey"', 'Key (id)=(1) is duplicated.'), $error);
    }

    public function testNotNullWordsAColumnMadeNotNullOverNulls(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->notNull(new NotNullViolationException('ALTER', 'pa', 'b', [], true));

        self::assertEquals(new DatabaseError('23502', null, 'column "b" of relation "pa" contains null values'), $error);
    }

    public function testNotNullCutsALongValueShort(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->notNull(new NotNullViolationException('INSERT', 'pa', 'b', ['id' => str_repeat('x', 70), 'name' => null, 'b' => null]));

        self::assertSame('Failing row contains (' . str_repeat('x', 64) . '..., null, null).', $error->detail);
    }

    public function testNotNullLeavesOutTheRowOfATableItDoesNotKnow(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->notNull(new NotNullViolationException('INSERT', 'nope', 'b'));

        self::assertNull($error->detail);
    }

    public function testForeignKeyWordsAChildRowWithoutItsParent(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->foreignKey(ForeignKeyViolationException::of('INSERT', 'child', 'foreign_0', 'parent', ['id'], [9]));

        self::assertEquals(new DatabaseError(
            '23503',
            null,
            'insert or update on table "child" violates foreign key constraint "child_pid_fkey"',
            'Key (pid)=(9) is not present in table "parent".',
        ), $error);
    }

    public function testForeignKeyWordsAParentRowAChildStillNames(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->foreignKey(ForeignKeyViolationException::of('DELETE', 'child', 'foreign_0', 'parent', ['id'], [1], true));

        self::assertEquals(new DatabaseError(
            '23503',
            null,
            'update or delete on table "parent" violates foreign key constraint "child_pid_fkey" on table "child"',
            'Key (id)=(1) is still referenced from table "child".',
        ), $error);
    }

    public function testForeignKeyOfATableItDoesNotKnowKeepsItsName(): void
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('pa', new TableDefinition(['id', 'name', 'b'], [], ['id'], ['id', 'name'], []));
        $registry->register('child', new TableDefinition(['id', 'pid'], [], ['id'], ['id'], [], foreignKeys: [
            'foreign_0' => new ForeignKeyDefinition(['pid'], 'parent', ['id']),
        ]));
        $errors = new PgSqlErrors($registry);
        $error = $errors->foreignKey(ForeignKeyViolationException::of('INSERT', 'other', 'foreign_0', 'parent', ['id'], [9]));

        self::assertSame('insert or update on table "other" violates foreign key constraint "foreign_0"', $error->message);
        self::assertNull($error->detail);
    }

    public function testSyntaxPointsAtTheTokenTheParserStoppedAt(): void
    {
        $cause = new SyntaxException(new Token(1, 'IDENT', 'SELEC', 0), [], 'SELEC 1');

        $error = PgSqlErrors::syntax(new UnsupportedSqlException('SELEC 1', 'Cannot analyze', $cause));

        self::assertEquals(new DatabaseError('42601', null, 'syntax error at or near "SELEC"', null, 1), $error);
    }

    public function testSyntaxCountsThePositionInCharacters(): void
    {
        $sql = "SELECT 'é' FROM";
        $cause = new SyntaxException(new Token(0, '$end', '', strlen($sql)), [], $sql);

        $error = PgSqlErrors::syntax(new UnsupportedSqlException($sql, 'Cannot analyze', $cause));

        self::assertEquals(new DatabaseError('42601', null, 'syntax error at end of input', null, 16), $error);
    }

    public function testSyntaxQuotesAStringThatIsNeverClosedFromItsQuote(): void
    {
        $cause = LexicalException::unterminated('quoted string', "SELECT 'abc", 7);

        $error = PgSqlErrors::syntax(new UnsupportedSqlException("SELECT 'abc", 'Cannot analyze', $cause));

        self::assertEquals(new DatabaseError('42601', null, 'unterminated quoted string at or near "\'abc"', null, 8), $error);
    }

    public function testSyntaxQuotesACommentThatIsNeverClosed(): void
    {
        $cause = LexicalException::unterminated('comment', 'SELECT /* x', 7);

        $error = PgSqlErrors::syntax(new UnsupportedSqlException('SELECT /* x', 'Cannot analyze', $cause));

        self::assertSame('unterminated /* comment at or near "/* x"', $error?->message);
    }

    public function testSyntaxQuotesACharacterNoTokenStartsWith(): void
    {
        $cause = LexicalException::unexpectedCharacter('SELECT ?', 7);

        $error = PgSqlErrors::syntax(new UnsupportedSqlException('SELECT ?', 'Cannot analyze', $cause));

        self::assertSame('syntax error at or near "?"', $error?->message);
    }

    public function testSyntaxIsNullForARefusalTheParserDidNotCause(): void
    {
        self::assertNull(PgSqlErrors::syntax(new UnsupportedSqlException('LISTEN x')));
    }

    public function testNameCutsTheLongerPartToFit63Bytes(): void
    {
        self::assertSame('t_pkey', PgSqlErrors::name('t', [], 'pkey'));
        self::assertSame(str_repeat('t', 29) . '_' . str_repeat('c', 29) . '_key', PgSqlErrors::name(str_repeat('t', 40), [str_repeat('c', 40)], 'key'));
    }

    public function testTextsWritesValuesAsPostgreSqlsTextOutput(): void
    {
        self::assertSame(['null', 't', 'f', '1', '1.5', 'x', 'array'], PgSqlErrors::texts([null, true, false, 1, 1.5, 'x', []]));
    }
}
