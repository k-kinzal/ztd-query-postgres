<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;

/**
 * Locates the text of a statement without the whitespace, comments and terminator around it.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class StatementText
{
    /**
     * Wraps one statement's SQL.
     */
    public function __construct(private Statement $statement)
    {
    }

    /**
     * Returns the span from the first token to the last one before the terminator, or null when the
     * statement holds no token.
     */
    public function body(): ?Span
    {
        $start = null;
        $end = null;
        foreach ($this->statement->tree()->tokens() as $token) {
            if ($token->name === ';' || $token->text === '') {
                continue;
            }
            $start ??= $token->offset;
            $end = $token->end();
        }

        return $start === null || $end === null ? null : new Span($start, $end);
    }

    /**
     * Returns the statement text without the whitespace, comments and terminator around it.
     */
    public function withoutTerminator(): string
    {
        return $this->body()?->slice($this->statement->toString()) ?? '';
    }
}
