<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlParser\Lexer\SourceException;
use SqlParser\PostgreSql\PostgreSqlParser;

/**
 * Reads PDO's question-mark placeholders the way PDO does, so that the PostgreSQL grammar can read them.
 *
 * PDO treats every `?` outside strings, quoted identifiers and comments as a positional placeholder, and
 * `??` as a literal question mark (the `?`, `?|` and `?&` operators). PostgreSQL itself numbers its
 * parameters `$1`, `$2`, ..., so each placeholder becomes the numbered parameter PDO binds it to, and each
 * `??` becomes the `?` the server receives. Only operator tokens are read: strings, quoted identifiers,
 * dollar-quoted bodies and comments are left as they are.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class PdoPlaceholders
{
    private static ?PostgreSqlParser $lexer = null;

    /**
     * Returns the SQL with `?` numbered as `$1`, `$2`, ... and `??` read as `?`. SQL the lexer cannot read
     * is returned unchanged.
     */
    public function number(string $sql): string
    {
        if (!str_contains($sql, '?')) {
            return $sql;
        }
        try {
            $tokens = (self::$lexer ??= new PostgreSqlParser())->tokenize($sql);
        } catch (SourceException) {
            return $sql;
        }
        $next = 1;
        $edits = [];
        foreach ($tokens as $token) {
            if ($token->name !== 'Op' || !str_contains($token->text, '?')) {
                continue;
            }
            $edits[] = [$token->offset, strlen($token->text), $this->operator($token->text, $next)];
        }
        foreach (array_reverse($edits) as [$offset, $length, $replacement]) {
            $before = $offset > 0 ? $sql[$offset - 1] : '';
            $after = $sql[$offset + $length] ?? '';
            if (str_starts_with($replacement, '$') && self::joins($before)) {
                $replacement = ' ' . $replacement;
            }
            if (self::joins($after) && ctype_digit(substr($replacement, -1))) {
                $replacement .= ' ';
            }
            $sql = substr_replace($sql, $replacement, $offset, $length);
        }

        return $sql;
    }

    /**
     * Reads the question marks of one operator token, numbering the placeholders from `$next`.
     */
    public function operator(string $text, int &$next): string
    {
        $result = '';
        $length = strlen($text);
        for ($index = 0; $index < $length; $index++) {
            $char = $text[$index];
            if ($char !== '?') {
                $result .= $char;

                continue;
            }
            if (($text[$index + 1] ?? '') === '?') {
                $result .= '?';
                $index++;

                continue;
            }
            $result .= ($result !== '' ? ' ' : '') . '$' . $next++;
            if ($index + 1 < $length) {
                $result .= ' ';
            }
        }

        return $result;
    }

    /**
     * Reports whether a character would join a `$n` written next to it into one token.
     */
    public static function joins(string $char): bool
    {
        return $char !== '' && (ctype_alnum($char) || $char === '_' || $char === '$');
    }
}
