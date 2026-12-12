<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use SqlSemantics\Span;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Sql\Analysis\SourceText;

#[CoversClass(SourceText::class)]
final class SourceTextTest extends TestCase
{
    public function testOfReturnsTheStatementTextWithoutEdits(): void
    {
        self::assertSame('SELECT 1', SourceText::of(AnalyzedSql::statement('SELECT 1'))->slice(new Span(0, 8)));
    }

    public function testWithEditsDropsTheEditsAnAddedEditContains(): void
    {
        $source = (new SourceText('SELECT a, b', []))->withEdits([[new Span(7, 8), 'x']])->withEdits([[new Span(7, 11), 'c']]);

        self::assertSame('SELECT c', $source->slice(new Span(0, 11)));
    }

    public function testSliceAppliesTheEditsInsideTheSpan(): void
    {
        $source = new SourceText('SELECT a, b FROM t', [[new Span(7, 8), 'aa'], [new Span(17, 18), 'u']]);

        self::assertSame('SELECT aa, b', $source->slice(new Span(0, 11)));
        self::assertSame('aa, b FROM u', $source->slice(new Span(7, 18)));
    }
}
