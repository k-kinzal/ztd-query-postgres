<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;

/**
 * The text of a statement with edits applied by span.
 *
 * A slice of the text applies the edits that lie inside it. An edit replaces the edits it contains,
 * so a whole clause can be replaced after a name inside it was.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class SourceText
{
    /**
     * @param list<array{Span, string}> $edits
     */
    public function __construct(private string $sql, private array $edits)
    {
    }

    /**
     * Returns the text of the statement, without edits.
     */
    public static function of(Statement $statement): self
    {
        return new self($statement->toString(), []);
    }

    /**
     * Returns a copy with more edits; an added edit drops the edits it contains.
     *
     * @param list<array{Span, string}> $edits
     */
    public function withEdits(array $edits): self
    {
        $kept = array_values(array_filter(
            $this->edits,
            static function (array $existing) use ($edits): bool {
                foreach ($edits as [$span]) {
                    if ($span->contains($existing[0])) {
                        return false;
                    }
                }

                return true;
            },
        ));

        return new self($this->sql, [...$kept, ...$edits]);
    }

    /**
     * Returns the text of a span with the edits inside it applied.
     */
    public function slice(Span $span): string
    {
        $inside = array_values(array_filter($this->edits, static fn (array $edit): bool => $span->contains($edit[0])));
        usort($inside, static fn (array $left, array $right): int => $right[0]->start <=> $left[0]->start);
        $text = $span->slice($this->sql);
        foreach ($inside as [$edited, $replacement]) {
            $text = substr_replace($text, $replacement, $edited->start - $span->start, $edited->length());
        }

        return $text;
    }
}
