<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Shadow\Mutation\Upsert;

use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Span;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Shadow\Mutation\UpsertColumnSource;
use ZtdQuery\Shadow\Mutation\UpsertExpression;
use ZtdQuery\Shadow\Mutation\UpsertExpressionKind;

/**
 * Reads the expressions of an upsert that ZTD evaluates itself from their grammar nodes: constants,
 * columns, `NOT`, unary `+` and `-`, arithmetic, comparisons, `AND` and `OR`.
 *
 * A column of `EXCLUDED` reads the incoming row; a column of the target, or an unqualified one, reads the
 * existing row.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class UpsertExpressions
{
    private const BINARY = [
        '+' => UpsertExpressionKind::Add,
        '-' => UpsertExpressionKind::Subtract,
        '*' => UpsertExpressionKind::Multiply,
        '/' => UpsertExpressionKind::Divide,
        '%' => UpsertExpressionKind::Modulo,
        '=' => UpsertExpressionKind::Equal,
        'NOT_EQUALS' => UpsertExpressionKind::NotEqual,
        '<' => UpsertExpressionKind::Less,
        'LESS_EQUALS' => UpsertExpressionKind::LessOrEqual,
        '>' => UpsertExpressionKind::Greater,
        'GREATER_EQUALS' => UpsertExpressionKind::GreaterOrEqual,
        'AND' => UpsertExpressionKind::And,
        'OR' => UpsertExpressionKind::Or,
    ];

    private const UNARY = [
        '+' => UpsertExpressionKind::UnaryPlus,
        '-' => UpsertExpressionKind::UnaryMinus,
        'NOT' => UpsertExpressionKind::Not,
    ];

    /**
     * @param array{string, string} $target The target's name and the name it is referred to by
     */
    public function __construct(private Statement $statement, private array $target, private string $sql)
    {
    }

    /**
     * Returns the expression that spans exactly the span, or null when ZTD cannot evaluate it.
     */
    public function at(Span $span): ?UpsertExpression
    {
        $node = (new StatementTokens($this->statement))->node('a_expr', $span);
        if ($node === null) {
            return null;
        }
        try {
            return $this->expression($node);
        } catch (UnsupportedSqlException) {
            return null;
        }
    }

    /**
     * Reads an `a_expr` or `c_expr` node.
     *
     * @throws UnsupportedSqlException When the expression is not one ZtdQuery can evaluate.
     */
    public function expression(Node $node): UpsertExpression
    {
        $children = array_values(array_filter(
            $node->children,
            static fn (Node|Token $child): bool => $child instanceof Token ? $child->text !== '' : $child->span() !== null,
        ));
        $first = $children[0] ?? null;
        $second = $children[1] ?? null;
        $third = $children[2] ?? null;
        if (count($children) === 1 && $first instanceof Node) {
            return $this->operand($first);
        }
        if (count($children) === 2 && $first instanceof Token && isset(self::UNARY[$first->name]) && $second instanceof Node) {
            return UpsertExpression::unary(self::UNARY[$first->name], $this->expression($second));
        }
        if (count($children) === 3 && $first instanceof Token && $first->name === '(' && $second instanceof Node && $second->name === 'a_expr') {
            return $this->expression($second);
        }
        if (count($children) === 3 && $first instanceof Node && $second instanceof Token && isset(self::BINARY[$second->name]) && $third instanceof Node) {
            return UpsertExpression::binary(self::BINARY[$second->name], $this->expression($first), $this->expression($third));
        }

        throw $this->unsupported();
    }

    /**
     * Reads the single operand an expression node wraps: a nested expression, a constant or a column.
     *
     * @throws UnsupportedSqlException When the operand is not one ZtdQuery can evaluate.
     */
    public function operand(Node $node): UpsertExpression
    {
        return match ($node->name) {
            'c_expr', 'a_expr' => $this->expression($node),
            'AexprConst' => $this->constant($node),
            'columnref' => $this->column($node),
            default => throw $this->unsupported(),
        };
    }

    /**
     * Reads a constant into the value ZtdQuery compares rows against.
     *
     * @throws UnsupportedSqlException When the constant is not a literal ZtdQuery can evaluate.
     */
    public function constant(Node $constant): UpsertExpression
    {
        $tokens = array_values(array_filter($constant->tokens(), static fn (Token $token): bool => $token->text !== ''));
        if (count($tokens) !== 1 || !in_array($tokens[0]->name, ['ICONST', 'FCONST', 'SCONST', 'NULL_P', 'TRUE_P', 'FALSE_P'], true)) {
            throw $this->unsupported();
        }
        if ($tokens[0]->name === 'SCONST' && $tokens[0]->text[0] !== "'") {
            throw $this->unsupported();
        }

        return UpsertExpression::literal(TokenDecoder::literal($tokens[0]));
    }

    /**
     * Reads a column reference as a column of the target row or of the proposed EXCLUDED row.
     *
     * @throws UnsupportedSqlException When the reference names neither row.
     */
    public function column(Node $node): UpsertExpression
    {
        $column = $this->statement->columnReferencesIn(StatementTokens::span($node))[0] ?? null;
        if ($column === null) {
            throw $this->unsupported();
        }

        return match (true) {
            $column->qualifier === 'excluded' => UpsertExpression::column(UpsertColumnSource::Incoming, $column->name),
            $column->qualifier === null, $column->qualifier === $this->target[0], $column->qualifier === $this->target[1]
                => UpsertExpression::column(UpsertColumnSource::Existing, $column->name),
            default => throw $this->unsupported(),
        };
    }

    /**
     * Returns the failure raised for an expression ZtdQuery cannot evaluate.
     */
    public function unsupported(): UnsupportedSqlException
    {
        return new UnsupportedSqlException($this->sql, 'Unsupported UPSERT expression');
    }
}
