<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlParser\Lexer\Token;

/**
 * Decodes one PostgreSQL token: an identifier to the name it denotes, a constant to its value.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class TokenDecoder
{
    /**
     * Returns the name an identifier or keyword token denotes: a double-quoted identifier without its
     * quotes, any other identifier folded to lower case, as PostgreSQL folds unquoted names.
     */
    public static function name(Token $token): string
    {
        $text = $token->text;
        if (strlen($text) >= 2 && $text[0] === '"' && $text[strlen($text) - 1] === '"') {
            return str_replace('""', '"', substr($text, 1, -1));
        }

        return strtolower($text);
    }

    /**
     * Reports whether a token can be read as a name: an identifier or a keyword spelled as a word.
     */
    public static function isName(Token $token): bool
    {
        if ($token->name === 'IDENT') {
            return !str_starts_with(strtoupper($token->text), 'U&');
        }

        $word = strtoupper($token->text);

        return $word !== '' && ctype_alpha($word[0]) && ($token->name === $word || $token->name === $word . '_P');
    }

    /**
     * Returns the value of a constant token: a plain string, an integer, a float, a boolean or null.
     * Any other token is returned as its text.
     */
    public static function literal(Token $token): string|int|float|bool|null
    {
        $text = $token->text;

        return match ($token->name) {
            'SCONST' => $text[0] === "'" ? str_replace("''", "'", substr($text, 1, -1)) : $text,
            'ICONST' => self::integer($text),
            'FCONST' => (float) str_replace('_', '', $text),
            'TRUE_P' => true,
            'FALSE_P' => false,
            'NULL_P' => null,
            default => $text,
        };
    }

    /**
     * Returns the value of an integer constant, decimal, hexadecimal, octal or binary, with `_` separators.
     */
    public static function integer(string $text): int|float
    {
        $digits = strtolower(str_replace('_', '', $text));
        $value = match (substr($digits, 0, 2)) {
            '0x' => hexdec(substr($digits, 2)),
            '0o' => octdec(substr($digits, 2)),
            '0b' => bindec(substr($digits, 2)),
            default => filter_var($digits, FILTER_VALIDATE_INT) === false ? (float) $digits : (int) $digits,
        };

        return is_float($value) && $value === floor($value) && abs($value) < PHP_INT_MAX ? (int) $value : $value;
    }
}
