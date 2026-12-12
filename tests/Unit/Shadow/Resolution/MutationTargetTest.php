<?php

declare(strict_types=1);

namespace Tests\Unit\Shadow\Resolution;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Exception\UnknownSchemaException;
use ZtdQuery\Platform\Postgres\Shadow\Resolution\MutationTarget;
use ZtdQuery\Shadow\ShadowStore;

#[CoversClass(MutationTarget::class)]
final class MutationTargetTest extends TestCase
{
    public function testStorageReturnsTheTableOfAKnownTarget(): void
    {
        $store = new ShadowStore();
        $store->set('logs', [['id' => 1]]);
        $target = new MutationTarget(AnalyzedSql::users(), $store);

        self::assertSame('users', $target->storage('users', 'DELETE FROM users'));
        self::assertSame('logs', $target->storage('logs', 'DELETE FROM logs'));

        $this->expectException(UnknownSchemaException::class);
        $target->storage('missing', 'DELETE FROM missing');
    }
}
