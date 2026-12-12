<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;

/**
 * The tokens and grammar nodes of an analyzed statement, located by span.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class StatementTokens
{
    /** @var list<Token> */
    private array $tokens;

    /**
     * Creates the reader of an analyzed statement's syntax tree.
     */
    public function __construct(private Statement $statement)
    {
        $this->tokens = array_values(array_filter(
            $statement->tree()->tokens(),
            static fn (Token $token): bool => $token->text !== '',
        ));
    }

    /**
     * Returns the tokens that lie inside a span, in text order.
     *
     * @return list<Token>
     */
    public function within(Span $span): array
    {
        return array_values(array_filter(
            $this->tokens,
            static fn (Token $token): bool => $span->start <= $token->offset && $token->end() <= $span->end,
        ));
    }

    /**
     * Returns the token that ends right before a span, or null at the start of the statement.
     */
    public function before(Span $span): ?Token
    {
        $before = null;
        foreach ($this->tokens as $token) {
            if ($token->end() > $span->start) {
                break;
            }
            $before = $token;
        }

        return $before;
    }

    /**
     * Returns the token that starts right after a span, or null at the end of the statement.
     */
    public function after(Span $span): ?Token
    {
        foreach ($this->tokens as $token) {
            if ($token->offset >= $span->end) {
                return $token;
            }
        }

        return null;
    }

    /**
     * Widens a span to the parentheses right around it, when there are.
     */
    public function parenthesized(Span $span): Span
    {
        $before = $this->before($span);
        $after = $this->after($span);
        if ($before?->name !== '(' || $after?->name !== ')') {
            return $span;
        }

        return new Span($before->offset, $after->end());
    }

    /**
     * Returns the grammar nodes of a name that hold at least one token.
     *
     * @return list<Node>
     */
    public function nodes(string $name): array
    {
        return array_values(array_filter(
            $this->statement->tree()->find($name),
            static fn (Node $node): bool => $node->span() !== null,
        ));
    }

    /**
     * Returns the grammar node that spans exactly the given span, or null.
     */
    public function node(string $name, Span $span): ?Node
    {
        foreach ($this->nodes($name) as $node) {
            if (self::span($node)->equals($span)) {
                return $node;
            }
        }

        return null;
    }

    /**
     * Returns the grammar node of the statement, such as `InsertStmt`, `TruncateStmt` or `TransactionStmtLegacy`, or null.
     */
    public function statementNode(): ?Node
    {
        $node = $this->nodes('toplevel_stmt')[0] ?? null;
        while ($node !== null && in_array($node->name, ['toplevel_stmt', 'stmt'], true)) {
            $next = null;
            foreach ($node->children as $child) {
                if ($child instanceof Node) {
                    $next = $child;

                    break;
                }
            }
            $node = $next;
        }

        return $node;
    }

    /**
     * Counts the statements of the text that hold a token.
     */
    public function statementCount(): int
    {
        return count($this->nodes('toplevel_stmt'));
    }

    /**
     * Returns the span of a node or a token.
     */
    public static function span(Node|Token $element): Span
    {
        if ($element instanceof Token) {
            return new Span($element->offset, $element->end());
        }
        $span = $element->span() ?? [0, 0];

        return new Span($span[0], $span[1]);
    }
}
