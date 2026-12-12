<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema\Create;

use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Schema\CheckConstraint as DeclaredCheck;
use SqlSemantics\Schema\TableDeclaration;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Schema\CheckConstraint;

/**
 * Reads the CHECK constraints of a PostgreSQL table as PostgreSQL reads them.
 *
 * A constraint without a name is named as PostgreSQL names it: `<table>_<column>_check` when its condition names
 * exactly one column, `<table>_check` otherwise, cut to 63 bytes, and with `1`, `2`, ... after `check` when the
 * name is taken by a constraint named before it.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class CheckConstraints
{
    /**
     * The longest name PostgreSQL keeps, in bytes (NAMEDATALEN - 1).
     */
    public const NAME_LENGTH = 63;

    /**
     * Returns the constraints a table declares, in declaration order, each with the name PostgreSQL gives it.
     *
     * An unnamed constraint avoids only the names of the constraints declared before it, so a later declared name
     * can repeat it; PostgreSQL refuses such a table.
     *
     * @return list<CheckConstraint>
     */
    public function of(TableDeclaration $declaration, Statement $statement): array
    {
        $declared = $declaration->checkConstraints;
        usort($declared, static fn (DeclaredCheck $a, DeclaredCheck $b): int => $a->expressionSpan->start <=> $b->expressionSpan->start);
        $taken = [];
        $tokens = new StatementTokens($statement);
        $columns = array_map(static fn ($column): string => $column->name, $declaration->columns);
        $checks = [];
        foreach ($declared as $check) {
            $name = $check->name;
            if ($name === null) {
                $named = $this->columns($tokens, $check, $columns);
                $name = self::chosenName($declaration->name->name, count($named) === 1 ? $named[0] : null, $taken);
            }
            $taken[$name] = true;
            $checks[] = new CheckConstraint($name, $check->expression);
        }

        return $checks;
    }

    /**
     * Returns the columns of the table a condition names, each once.
     *
     * A name that calls a function, qualifies another, or follows `::` as a type is not a column.
     *
     * @param list<string> $columns
     * @return list<string>
     */
    public function columns(StatementTokens $tokens, DeclaredCheck $check, array $columns): array
    {
        $within = $tokens->within($check->expressionSpan);
        $named = [];
        foreach ($within as $index => $token) {
            $next = $within[$index + 1]->text ?? null;
            $previous = $within[$index - 1]->text ?? null;
            if (!TokenDecoder::isName($token) || in_array($next, ['(', '.'], true) || $previous === '::') {
                continue;
            }
            $name = TokenDecoder::name($token);
            if (in_array($name, $columns, true)) {
                $named[$name] = $name;
            }
        }

        return array_values($named);
    }

    /**
     * Returns the name PostgreSQL chooses for a check, as ChooseConstraintName() does.
     *
     * @param array<string, true> $taken
     */
    public static function chosenName(string $table, ?string $column, array $taken): string
    {
        $name = self::objectName($table, $column, 'check');
        for ($pass = 1; isset($taken[$name]); $pass++) {
            $name = self::objectName($table, $column, 'check' . $pass);
        }

        return $name;
    }

    /**
     * Joins the parts of a name with underscores, cutting the longer of the first two until it fits, as
     * makeObjectName() does.
     */
    public static function objectName(string $first, ?string $second, string $label): string
    {
        $available = self::NAME_LENGTH - strlen($label) - 1 - ($second === null ? 0 : 1);
        $firstLength = strlen($first);
        $secondLength = $second === null ? 0 : strlen($second);
        while ($firstLength + $secondLength > $available) {
            if ($firstLength > $secondLength) {
                $firstLength--;
            } else {
                $secondLength--;
            }
        }
        $first = mb_strcut($first, 0, $firstLength, 'UTF-8');
        $parts = [$first];
        if ($second !== null) {
            $parts[] = mb_strcut($second, 0, $secondLength, 'UTF-8');
        }
        $parts[] = $label;

        return implode('_', $parts);
    }
}
