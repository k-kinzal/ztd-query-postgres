<?php

declare(strict_types=1);

namespace Tests\Unit\Sql\Analysis;

use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Tests\Fake\AnalyzedSql;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;

#[CoversClass(TokenDecoder::class)]
final class TokenDecoderTest extends TestCase
{
    public function testNameFoldsUnquotedNamesAndUnquotesQuotedOnes(): void
    {
        self::assertSame('users', TokenDecoder::name(AnalyzedSql::token('Users')));
        self::assertSame('My "Table"', TokenDecoder::name(AnalyzedSql::token('"My ""Table"""')));
    }

    public function testIsNameAcceptsIdentifiersAndKeywordsSpelledAsWords(): void
    {
        self::assertTrue(TokenDecoder::isName(AnalyzedSql::token('users')));
        self::assertTrue(TokenDecoder::isName(AnalyzedSql::token('name')));
        self::assertTrue(TokenDecoder::isName(AnalyzedSql::token('table')));
        self::assertFalse(TokenDecoder::isName(AnalyzedSql::token('U&"d\0061t"')));
        self::assertFalse(TokenDecoder::isName(AnalyzedSql::token(',')));
    }

    public function testLiteralReturnsTheValueOfAConstant(): void
    {
        self::assertSame("it's", TokenDecoder::literal(AnalyzedSql::token("'it''s'")));
        self::assertSame(255, TokenDecoder::literal(AnalyzedSql::token('0xFF')));
        self::assertSame(1.5, TokenDecoder::literal(AnalyzedSql::token('1.5')));
        self::assertTrue(TokenDecoder::literal(AnalyzedSql::token('TRUE')));
        self::assertFalse(TokenDecoder::literal(AnalyzedSql::token('false')));
        self::assertNull(TokenDecoder::literal(AnalyzedSql::token('NULL')));
        self::assertSame('$1', TokenDecoder::literal(AnalyzedSql::token('$1')));
    }

    public function testIntegerReadsEveryIntegerSpelling(): void
    {
        self::assertSame(1000, TokenDecoder::integer('1_000'));
        self::assertSame(8, TokenDecoder::integer('0o10'));
        self::assertSame(5, TokenDecoder::integer('0b101'));
        self::assertSame(9.9999999999999999E+19, TokenDecoder::integer('99999999999999999999'));
    }
}
