<?php

declare(strict_types=1);

namespace Tests\Unit\Rewrite\Projection;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Platform\Postgres\Rewrite\Projection\IdentityOverride;

#[CoversClass(IdentityOverride::class)]
final class IdentityOverrideTest extends TestCase
{
    public function testListsWhatAnInsertCanOverride(): void
    {
        self::assertSame([IdentityOverride::SystemValue, IdentityOverride::UserValue], IdentityOverride::cases());
    }
}
