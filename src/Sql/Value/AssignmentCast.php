<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Value;

use ZtdQuery\Schema\ColumnDeclaration;

/**
 * Converts a value written to a column the way PostgreSQL's assignment converts it.
 *
 * An INSERT, UPDATE or MERGE converts each value to the type of its column with an assignment cast, which differs
 * from an explicit `CAST` in how it applies a length: a string longer than a `CHAR(n)` or `VARCHAR(n)` column is
 * an error unless what does not fit is only spaces, a bit string must fill a `BIT(n)` column exactly, and one
 * longer than a `BIT VARYING(n)` column is an error, where an explicit cast cuts or pads the value instead. The
 * value is therefore cast to the type without its length, and the length is applied by the server's own length
 * function for the type, called as an assignment calls it, so that the error is the one PostgreSQL raises.
 *
 * An assignment also accepts fewer types than an explicit cast: `CAST(0 AS BOOLEAN)` is false, but PostgreSQL
 * refuses to write the integer `0` to a boolean column. A value written to a boolean column is therefore made
 * the operand of `AND TRUE`, which PostgreSQL converts to boolean by the same assignment rules: a string literal
 * or a parameter is read as a boolean, a boolean is kept, NULL stays NULL, and a value of any type with no
 * assignment cast to boolean, such as an integer or a text, is refused with SQLSTATE 42804 before the statement
 * runs. Any other type is cast to the column's type.
 *
 * A value read from a query that has already read its string literals as text, such as a column of the CTE an
 * `INSERT ... SELECT` is rewritten over, is cast to boolean explicitly instead: PostgreSQL reads a string literal
 * at the top of the select list of `INSERT ... SELECT` as the column's type, and only an explicit cast reads the
 * text it has become the same way. Such a value is not refused for its type.
 *
 * @visibility root
 * @example Apply a VARCHAR length as an assignment does
 *     $cast = new \ZtdQuery\Platform\Postgres\Sql\Value\AssignmentCast();
 *     $cast->render("'abc'", new \ZtdQuery\Schema\ColumnDeclaration(\ZtdQuery\Schema\ColumnTypeFamily::STRING, 'VARCHAR(5)')) // => "pg_catalog.\"varchar\"(CAST('abc' AS VARCHAR), 9, false)"
 *     $cast->render('1', new \ZtdQuery\Schema\ColumnDeclaration(\ZtdQuery\Schema\ColumnTypeFamily::INTEGER, 'INT')) // => 'CAST(1 AS INTEGER)'
 *     $cast->render('$1', new \ZtdQuery\Schema\ColumnDeclaration(\ZtdQuery\Schema\ColumnTypeFamily::BOOLEAN, 'bool')) // => '(($1) AND TRUE)'
 */
final class AssignmentCast
{
    /**
     * Renders the conversion of an expression to the type of the column it is written to.
     *
     * @param bool $literalsAsText Whether the expression reads a query whose string literals are text already
     */
    public function render(string $expression, ColumnDeclaration $type, bool $literalsAsText = false): string
    {
        $target = (new CastTypeMapper())->map($type);
        if ($target === 'BOOLEAN' && !$literalsAsText) {
            return "(($expression) AND TRUE)";
        }
        $pattern = '/^(VARCHAR|CHARACTER VARYING|CHAR|CHARACTER|BPCHAR|BIT VARYING|VARBIT|BIT)\s*\(\s*(\d+)\s*\)$/i';
        if (preg_match($pattern, $target, $matches) !== 1) {
            return "CAST($expression AS $target)";
        }
        $length = (int) $matches[2];
        [$function, $base, $modifier] = match (strtoupper($matches[1])) {
            'VARCHAR', 'CHARACTER VARYING' => ['"varchar"', 'VARCHAR', $length + 4],
            'CHAR', 'CHARACTER', 'BPCHAR' => ['"bpchar"', 'BPCHAR', $length + 4],
            'BIT' => ['"bit"', '"bit"', $length],
            default => ['"varbit"', 'VARBIT', $length],
        };

        return "pg_catalog.$function(CAST($expression AS $base), $modifier, false)";
    }
}
