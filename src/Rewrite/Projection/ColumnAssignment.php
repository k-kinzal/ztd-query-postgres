<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

use SqlParser\Lexer\Token;
use SqlSemantics\Span;
use ZtdQuery\Exception\InvalidStatementException;
use ZtdQuery\Platform\Postgres\Rewrite\Shadow\ShadowRelations;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Value\AssignmentCast;
use ZtdQuery\Platform\Postgres\Sql\Value\CastTypeMapper;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;

/**
 * The value an `INSERT`, `UPDATE`, `ON CONFLICT DO UPDATE` or `MERGE` writes to a column, converted to the
 * column's type when it is written, as PostgreSQL converts it.
 *
 * The conversion is an assignment (see {@see AssignmentCast}), so a value the column cannot hold fails the write
 * that writes it, with PostgreSQL's error, and never reaches the shadow. Whether a value of the type of the
 * expression can be assigned to a boolean column is PostgreSQL's decision too. For other columns, a value written
 * as a number or as `TRUE` or `FALSE` has a type the statement spells out; when PostgreSQL has no assignment cast
 * from that type to the column's, as from `boolean` to `integer`, the statement is refused, as PostgreSQL refuses
 * it before it runs, rather than cast explicitly. A parameter takes the column's type, as it does in PostgreSQL,
 * so a value the type does not read fails when it is bound: the empty string PDO binds for `false` given as a
 * string is no boolean.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class ColumnAssignment
{
    /**
     * Creates the converter of the values written to the tables of a statement.
     */
    public function __construct(private ShadowRelations $relations, private StatementTokens $tokens)
    {
    }

    /**
     * Converts an expression written to a column; the span is where the statement writes it, or null for a value
     * the statement does not write, such as the column's default.
     *
     * @param bool $literalsAsText Whether the expression reads a query whose string literals are text already
     *     (see {@see AssignmentCast})
     * @throws InvalidStatementException When PostgreSQL cannot assign the value the statement writes to the column.
     */
    public function of(string $expression, ?Span $span, string $table, string $column, string $sql, bool $literalsAsText = false): string
    {
        $relation = $this->relations->get($table);
        $type = $relation === null || isset($relation['viewSql']) ? null : ($relation['columnTypes'][$column] ?? null);
        if (!$type instanceof ColumnDeclaration) {
            return $expression;
        }
        $tokens = $span === null ? [] : $this->tokens->within($span);
        $literal = $this->literalType($tokens);
        if ($literal !== null && !$this->assignable($literal, $type)) {
            throw new InvalidStatementException($sql, 'datatype_mismatch', sprintf(
                'column "%s" is of type %s but expression is of type %s',
                $column,
                strtolower(str_ends_with(trim($type->nativeType, " \n\r\t\v\x00"), ']') ? trim($type->nativeType, " \n\r\t\v\x00") : (new CastTypeMapper())->map($type)),
                $literal,
            ));
        }
        return (new AssignmentCast())->render($expression, $type, $literalsAsText);
    }

    /**
     * Returns the type of a value written as a number or as `TRUE` or `FALSE`, inside parentheses or not and a
     * number signed or not; null for any other value.
     *
     * A whole number is an `integer` when it fits in four bytes, a `bigint` when it fits in eight, and a
     * `numeric` otherwise, as is any number with a fraction or an exponent.
     *
     * @param list<Token> $tokens
     */
    public function literalType(array $tokens): ?string
    {
        $names = array_values(array_filter(
            array_map(static fn (Token $token): string => $token->name, $tokens),
            static fn (string $name): bool => $name !== '(' && $name !== ')',
        ));
        $texts = array_values(array_filter(
            array_map(static fn (Token $token): string => $token->text, $tokens),
            static fn (string $text): bool => $text !== '(' && $text !== ')',
        ));
        $signs = 0;
        while (isset($names[$signs]) && ($names[$signs] === '-' || $names[$signs] === '+')) {
            $signs++;
        }
        if (count($names) !== $signs + 1) {
            return null;
        }
        $digits = ltrim(str_replace('_', '', $texts[$signs]), '0');

        return match (true) {
            $signs === 0 && ($names[0] === 'TRUE_P' || $names[0] === 'FALSE_P') => 'boolean',
            $names[$signs] === 'ICONST' => 'integer',
            $names[$signs] === 'FCONST' && ctype_digit($digits) && (string) (int) $digits === $digits => 'bigint',
            $names[$signs] === 'FCONST' => 'numeric',
            default => null,
        };
    }

    /**
     * Answers whether PostgreSQL assigns a value of a literal's type to a column of the type.
     *
     * A number is assigned to any numeric or character column and a boolean to a character column: an implicit
     * or assignment cast exists, or the conversion goes through text into a character type. Neither is assigned
     * to an array or to any other type ZTD knows. A boolean column, and a type ZTD does not know, such as a domain
     * or an extension's type, are left to the server.
     *
     * @param string $literal `integer`, `bigint`, `numeric` or `boolean`
     */
    public function assignable(string $literal, ColumnDeclaration $type): bool
    {
        if (str_ends_with(trim($type->nativeType, " \n\r\t\v\x00"), ']')) {
            return false;
        }

        return match ($type->family) {
            ColumnTypeFamily::UNKNOWN, ColumnTypeFamily::BOOLEAN, ColumnTypeFamily::STRING, ColumnTypeFamily::TEXT => true,
            ColumnTypeFamily::INTEGER, ColumnTypeFamily::FLOAT, ColumnTypeFamily::DOUBLE, ColumnTypeFamily::DECIMAL => $literal !== 'boolean',
            ColumnTypeFamily::DATE, ColumnTypeFamily::TIME, ColumnTypeFamily::DATETIME, ColumnTypeFamily::TIMESTAMP,
            ColumnTypeFamily::BINARY, ColumnTypeFamily::JSON => false,
        };
    }
}
