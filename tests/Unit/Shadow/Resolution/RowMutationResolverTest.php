<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Resolution;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Clause\DeleteClause;
use SqlSemantics\Clause\MergeClause;
use SqlSemantics\Clause\UpdateClause;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\RowMutationResolver;
use ZtdQuery\Shadow\Mutation\Row\DeleteMutation;
use ZtdQuery\Shadow\Mutation\Row\UpdateMutation;
use ZtdQuery\Shadow\Mutation\Table\MultiTruncateMutation;
use ZtdQuery\Shadow\Mutation\Table\SynchronizeMutation;
use ZtdQuery\Shadow\Mutation\Table\TruncateMutation;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(RowMutationResolver::class)]
final class RowMutationResolverTest extends TestCase
{
    public function testResolveUpdateUpdatesTheTarget(): void
    {
        $update = AnalyzedSql::onUsers('UPDATE users SET name = 1')->writeClauses()[0];
        self::assertInstanceOf(UpdateClause::class, $update);

        $mutation = (new RowMutationResolver(AnalyzedSql::users(), new ShadowStore()))->resolveUpdate($update->targets[0], 'UPDATE users SET name = 1');

        self::assertEquals(new UpdateMutation('users', AnalyzedSql::users()->get('users')->primaryKeys ?? [], AnalyzedSql::users()->get('users'), 'UPDATE users SET name = 1', true), $mutation);
        self::assertSame('users', $mutation->tableName());
    }

    public function testResolveDeleteDeletesFromTheTarget(): void
    {
        $delete = AnalyzedSql::onUsers('DELETE FROM users')->writeClauses()[0];
        self::assertInstanceOf(DeleteClause::class, $delete);

        self::assertInstanceOf(DeleteMutation::class, (new RowMutationResolver(AnalyzedSql::users(), new ShadowStore()))->resolveDelete($delete->targets[0], 'DELETE FROM users'));
    }

    public function testResolveMergeSynchronizesTheTarget(): void
    {
        $sql = 'MERGE INTO users USING users s ON users.id = s.id WHEN MATCHED THEN DELETE';
        $merge = AnalyzedSql::onUsers($sql)->writeClauses()[0];
        self::assertInstanceOf(MergeClause::class, $merge);

        self::assertInstanceOf(SynchronizeMutation::class, (new RowMutationResolver(AnalyzedSql::users(), new ShadowStore()))->resolveMerge($merge->target, $sql));
    }

    public function testResolveTruncateEmptiesEveryTable(): void
    {
        $resolver = new RowMutationResolver(AnalyzedSql::users(), new ShadowStore());
        $one = AnalyzedSql::onUsers('TRUNCATE users')->tableReferences();
        $two = AnalyzedSql::onUsers('TRUNCATE users, logs')->tableReferences();

        self::assertInstanceOf(TruncateMutation::class, $resolver->resolveTruncate($one));
        $multi = $resolver->resolveTruncate($two);
        self::assertInstanceOf(MultiTruncateMutation::class, $multi);
        self::assertSame(['users', 'logs'], $multi->tableNames());
    }
}
