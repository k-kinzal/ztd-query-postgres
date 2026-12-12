<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Connection\Parameter;

use SqlParser\Lexer\SourceException;
use SqlParser\PostgreSql\PostgreSqlParser;
use ZtdQuery\Platform\ParameterBindingCompiler;
use ZtdQuery\Platform\SqlPlaceholderEscaper;

/**
 * Binds the parameters of a rewritten PostgreSQL statement through PDO.
 *
 * The rewriter numbers PDO's positional `?` placeholders as `$1`, `$2`, ... before it reads a statement,
 * so every `?` left in the rewritten SQL belongs to an operator. Read with the PostgreSQL lexer, each
 * `$n` becomes the named placeholder `:__ztd_pdo_n` bound to the n-th positional value, and each `?` of
 * an operator is written `??`, which PDO sends to the server as `?`. Strings, quoted identifiers,
 * dollar-quoted bodies and comments are left as they are.
 *
 * It also writes SQL that PDO sends as it is, by `exec()` or by an emulated `query()`, in the form the rewriter
 * reads: each `?` of an operator is written `??`, so that no `?` reads as a placeholder.
 */
final class PgSqlPdoParameterBindingCompiler implements ParameterBindingCompiler, SqlPlaceholderEscaper
{
    private static ?PostgreSqlParser $lexer = null;

    /**
     * Binds PDO placeholders using the PostgreSQL lexical rules.
     *
     * @param array<int|string, mixed>|null $params
     *
     * @return array{sql: string, params: array<int|string, mixed>|null}
     */
    public function compile(string $sql, ?array $params): array
    {
        try {
            $tokens = (self::$lexer ??= new PostgreSqlParser())->tokenize($sql);
        } catch (SourceException) {
            return ['sql' => $sql, 'params' => $params];
        }
        $compiled = '';
        $offset = 0;
        $positions = [];
        foreach ($tokens as $token) {
            $replacement = null;
            if ($token->name === 'PARAM') {
                $position = (int) substr($token->text, 1);
                if ($position >= 1) {
                    $positions[$position] = $position;
                    $replacement = ':__ztd_pdo_' . $position;
                }
            } elseif ($token->name === 'Op' && str_contains($token->text, '?')) {
                $replacement = str_replace('?', '??', $token->text);
            }
            if ($replacement === null) {
                continue;
            }
            $compiled .= substr($sql, $offset, $token->offset - $offset) . $replacement;
            $offset = $token->offset + strlen($token->text);
        }
        $compiled .= substr($sql, $offset);
        if ($positions === [] || $params === null) {
            return ['sql' => $compiled, 'params' => $params];
        }
        $mapped = [];
        foreach ($positions as $position) {
            if (array_key_exists($position - 1, $params)) {
                $mapped['__ztd_pdo_' . $position] = $params[$position - 1];
            }
        }

        return ['sql' => $compiled, 'params' => $mapped];
    }

    /**
     * Writes each `?` of an operator as `??`, so that a reader of PDO placeholders finds none; SQL the lexer
     * cannot read is returned unchanged.
     *
     * @param string $sql SQL whose question marks are all the server's
     * @return string The SQL with every operator's question marks doubled
     */
    public function escape(string $sql): string
    {
        if (!str_contains($sql, '?')) {
            return $sql;
        }
        try {
            $tokens = (self::$lexer ??= new PostgreSqlParser())->tokenize($sql);
        } catch (SourceException) {
            return $sql;
        }
        foreach (array_reverse($tokens) as $token) {
            if ($token->name === 'Op' && str_contains($token->text, '?')) {
                $sql = substr_replace($sql, str_replace('?', '??', $token->text), $token->offset, strlen($token->text));
            }
        }

        return $sql;
    }
}
