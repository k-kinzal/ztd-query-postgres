<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Error;

use SqlParser\Lexer\LexicalException;
use SqlParser\Parser\SyntaxException;
use Stringable;
use ZtdQuery\Exception\ColumnAlreadyExistsException;
use ZtdQuery\Exception\ColumnNotFoundException;
use ZtdQuery\Exception\Constraint\RowAffectedTwiceException;
use ZtdQuery\Exception\Database\DatabaseError;
use ZtdQuery\Exception\Database\ErrorDialect;
use ZtdQuery\Exception\DuplicateKeyException;
use ZtdQuery\Exception\ForeignKeyViolationException;
use ZtdQuery\Exception\NotNullViolationException;
use ZtdQuery\Exception\SimulationException;
use ZtdQuery\Exception\TableAlreadyExistsException;
use ZtdQuery\Exception\UnsupportedSqlException;
use ZtdQuery\Schema\TableDefinitionRegistry;

/**
 * Words ZTD's refusals the way PostgreSQL words its own errors.
 *
 * The SQLSTATEs, messages and details are those PostgreSQL reports for the same statement: 23505 for a
 * repeated key, 23502 for a null in a NOT NULL column, 23503 for a broken foreign key, 21000 for an upsert
 * that touches a row twice, 42P07 and 42701 for something that already exists, 42703 for a column that does
 * not, and 42601 for SQL it cannot parse, with the position in the statement it points at.
 *
 * PostgreSQL names the constraints it creates for itself; ZTD names those of a table it creates differently,
 * so a refusal names them as PostgreSQL would have: `<table>_pkey`, `<table>_<columns>_key` and
 * `<table>_<columns>_fkey`.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class PgSqlErrors implements ErrorDialect
{
    /**
     * The longest value PostgreSQL quotes in full in the row a refusal reports, in bytes.
     */
    private const MAX_FIELD_LENGTH = 64;

    /**
     * The longest name PostgreSQL gives an object, in bytes: NAMEDATALEN less its terminating byte.
     */
    private const MAX_NAME_LENGTH = 63;

    /**
     * @param TableDefinitionRegistry $registry Tables of the session, whose columns and foreign keys a refusal reports
     */
    public function __construct(private readonly TableDefinitionRegistry $registry)
    {
    }

    /**
     * {@inheritDoc}
     */
    public function refusal(SimulationException $refusal): ?DatabaseError
    {
        return match (true) {
            $refusal instanceof DuplicateKeyException => $this->duplicate($refusal),
            $refusal instanceof NotNullViolationException => $this->notNull($refusal),
            $refusal instanceof ForeignKeyViolationException => $this->foreignKey($refusal),
            $refusal instanceof RowAffectedTwiceException => new DatabaseError(
                '21000',
                null,
                'ON CONFLICT DO UPDATE command cannot affect row a second time',
                null,
                null,
                'Ensure that no rows proposed for insertion within the same command have duplicate constrained values.',
            ),
            $refusal instanceof TableAlreadyExistsException => new DatabaseError('42P07', null, sprintf('relation "%s" already exists', $refusal->getTableName())),
            $refusal instanceof ColumnAlreadyExistsException => new DatabaseError('42701', null, sprintf('column "%s" of relation "%s" already exists', $refusal->getColumnName(), $refusal->getTableName())),
            $refusal instanceof ColumnNotFoundException => new DatabaseError('42703', null, sprintf('column "%s" of relation "%s" does not exist', $refusal->getColumnName(), $refusal->getTableName())),
            $refusal instanceof UnsupportedSqlException => self::syntax($refusal),
            default => null,
        };
    }

    /**
     * {@inheritDoc}
     *
     * ZTD makes PostgreSQL fail no rewritten statement in its place.
     */
    public function raisedRefusal(string $message): ?DatabaseError
    {
        return null;
    }

    /**
     * Answers 23505: the unique constraint and the repeated values, or the index PostgreSQL could not build
     * over rows that already repeat them.
     */
    public function duplicate(DuplicateKeyException $refusal): DatabaseError
    {
        $table = $refusal->getTableName();
        $columns = array_map('strval', array_keys($refusal->getKeyValues()));
        $values = self::texts($refusal->getKeyValues());
        $keyName = $refusal->getKeyName();
        $name = match (true) {
            $keyName === 'PRIMARY' => self::name($table, [], 'pkey'),
            str_ends_with($keyName, '_UNIQUE'), preg_match('/^unique_\d+$/', $keyName) === 1 => self::name($table, $columns, 'key'),
            default => $keyName,
        };
        $key = sprintf('Key (%s)=(%s)', implode(', ', $columns), implode(', ', $values));

        return $refusal->isAltered()
            ? new DatabaseError('23505', null, sprintf('could not create unique index "%s"', $name), $key . ' is duplicated.')
            : new DatabaseError('23505', null, sprintf('duplicate key value violates unique constraint "%s"', $name), $key . ' already exists.');
    }

    /**
     * Answers 23502: the column and the row that holds the null, or the column a table cannot make NOT NULL
     * because rows it already holds are null in it.
     */
    public function notNull(NotNullViolationException $refusal): DatabaseError
    {
        $table = $refusal->getTableName();
        if ($refusal->isAltered()) {
            return new DatabaseError('23502', null, sprintf('column "%s" of relation "%s" contains null values', $refusal->getColumnName(), $table));
        }
        $row = $refusal->getRow();
        $values = [];
        foreach ($this->registry->get($table)->columns ?? [] as $column) {
            $values[] = $row[$column] ?? null;
        }
        $values = array_map(
            static fn (string $text): string => strlen($text) > self::MAX_FIELD_LENGTH ? mb_strcut($text, 0, self::MAX_FIELD_LENGTH, 'UTF-8') . '...' : $text,
            self::texts($values),
        );

        return new DatabaseError(
            '23502',
            null,
            sprintf('null value in column "%s" of relation "%s" violates not-null constraint', $refusal->getColumnName(), $table),
            $values === [] ? null : sprintf('Failing row contains (%s).', implode(', ', $values)),
        );
    }

    /**
     * Answers 23503: a row naming a key its parent does not hold, or a parent row a child still names.
     */
    public function foreignKey(ForeignKeyViolationException $refusal): DatabaseError
    {
        $child = $refusal->getTableName();
        $parent = $refusal->getReferencedTable();
        $name = $refusal->getConstraintName();
        $foreignKey = $this->registry->get($child)?->foreignKeys[$name] ?? null;
        $columns = $foreignKey->columns ?? [];
        if (preg_match('/^foreign_\d+$/', $name) === 1 && $columns !== []) {
            $name = self::name($child, $columns, 'fkey');
        }
        $values = self::texts($refusal->getValues());
        $shown = $refusal->isStillReferenced() ? ($foreignKey->referencedColumns ?? [$refusal->getReferencedColumn()]) : $columns;
        $key = sprintf('Key (%s)=(%s)', implode(', ', $shown), implode(', ', $values));

        return $refusal->isStillReferenced()
            ? new DatabaseError(
                '23503',
                null,
                sprintf('update or delete on table "%s" violates foreign key constraint "%s" on table "%s"', $parent, $name, $child),
                sprintf('%s is still referenced from table "%s".', $key, $child),
            )
            : new DatabaseError(
                '23503',
                null,
                sprintf('insert or update on table "%s" violates foreign key constraint "%s"', $child, $name),
                $shown === [] ? null : sprintf('%s is not present in table "%s".', $key, $parent),
            );
    }

    /**
     * Answers 42601 for SQL ZTD's parser stopped in, pointing at the token it stopped at.
     */
    public static function syntax(UnsupportedSqlException $refusal): ?DatabaseError
    {
        $cause = $refusal->getPrevious();
        while ($cause !== null && !$cause instanceof SyntaxException && !$cause instanceof LexicalException) {
            $cause = $cause->getPrevious();
        }
        if (!$cause instanceof SyntaxException && !$cause instanceof LexicalException) {
            return null;
        }
        $sql = $refusal->getSql();
        $position = mb_strlen(substr($sql, 0, $cause->offset), 'UTF-8') + 1;
        $rest = substr($sql, $cause->offset);
        if ($cause instanceof SyntaxException) {
            $message = $cause->token->text === '' ? 'syntax error at end of input' : sprintf('syntax error at or near "%s"', $cause->token->text);

            return new DatabaseError('42601', null, $message, null, $position);
        }
        $construct = preg_match('/^Unterminated (.+) at line \d+, column \d+$/', $cause->getMessage(), $match) === 1 ? $match[1] : null;
        $message = match ($construct) {
            null => sprintf('syntax error at or near "%s"', mb_substr($rest, 0, 1, 'UTF-8')),
            'comment' => sprintf('unterminated /* comment at or near "%s"', $rest),
            default => sprintf('unterminated %s at or near "%s"', $construct, $rest),
        };

        return new DatabaseError('42601', null, $message, null, $position);
    }

    /**
     * Answers the name PostgreSQL chooses for a constraint it names itself: the table, the columns and a
     * label joined by `_`, the table and the columns cut short to fit 63 bytes.
     *
     * @param list<string> $columns
     */
    public static function name(string $table, array $columns, string $label): string
    {
        $middle = implode('_', $columns);
        $room = self::MAX_NAME_LENGTH - strlen($label) - 1 - ($middle === '' ? 0 : 1);
        while (strlen($table) + strlen($middle) > $room) {
            if (strlen($table) > strlen($middle)) {
                $table = mb_strcut($table, 0, strlen($table) - 1, 'UTF-8');
            } else {
                $middle = mb_strcut($middle, 0, strlen($middle) - 1, 'UTF-8');
            }
        }

        return implode('_', array_filter([$table, $middle, $label], static fn (string $part): bool => $part !== ''));
    }

    /**
     * Writes values as PostgreSQL's text output writes them in a key or a row, a null as `null`.
     *
     * @template TValue
     * @param array<array-key, TValue> $values
     * @return list<string>
     */
    public static function texts(array $values): array
    {
        $texts = [];
        foreach ($values as $value) {
            $texts[] = match (true) {
                $value === null => 'null',
                is_bool($value) => $value ? 't' : 'f',
                is_scalar($value), $value instanceof Stringable => (string) $value,
                default => get_debug_type($value),
            };
        }

        return $texts;
    }
}
