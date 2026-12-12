<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Connection\Copy;

use SqlParser\Lexer\SourceException;
use SqlParser\Lexer\Token;
use SqlParser\PostgreSql\PostgreSqlParser;
use ValueError;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Schema\TableDefinition;

/**
 * Reads the relation and field list a COPY call names, with the PostgreSQL lexer: unquoted names fold to
 * lower case, quoted ones keep their case.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class TargetColumns
{
    private static ?PostgreSqlParser $lexer = null;

    /**
     * Returns the components of a table name: the table, or the schema and the table.
     *
     * @return non-empty-list<string>
     * @throws ValueError
     */
    public function relationParts(string $tableName): array
    {
        $parts = $this->names($tableName, '.', 'table name');
        if ($parts === []) {
            throw new ValueError('PostgreSQL COPY table name must not be empty.');
        }
        if (count($parts) > 2) {
            throw new ValueError('PostgreSQL COPY table name may contain at most a schema and table component.');
        }

        return $parts;
    }

    /**
     * Returns the columns COPY fills: the listed fields, or every column that is not generated.
     *
     * @return list<string>
     * @throws ValueError
     */
    public function columns(?string $fields, TableDefinition $definition): array
    {
        if ($fields === null) {
            $columns = [];
            foreach ($definition->columns as $column) {
                if (!isset($definition->generatedExpressions[$column])) {
                    $columns[] = $column;
                }
            }

            return $columns;
        }
        $columns = [];
        foreach ($this->names($fields, ',', 'field') as $column) {
            if (in_array($column, $columns, true)) {
                throw new ValueError(sprintf('PostgreSQL COPY field "%s" is specified more than once.', $column));
            }
            $columns[] = $column;
        }
        if ($columns === []) {
            throw new ValueError('PostgreSQL COPY fields must contain at least one column identifier.');
        }

        return $columns;
    }

    /**
     * Reads names separated by a punctuation token.
     *
     * @return list<string>
     * @throws ValueError
     */
    public function names(string $text, string $separator, string $subject): array
    {
        try {
            $tokens = (self::$lexer ??= new PostgreSqlParser())->tokenize($text);
        } catch (SourceException $failure) {
            throw new ValueError(sprintf('PostgreSQL COPY %s must be a valid identifier.', $subject), 0, $failure);
        }
        $tokens = array_values(array_filter($tokens, static fn (Token $token): bool => $token->text !== ''));
        $names = [];
        foreach ($tokens as $index => $token) {
            if ($index % 2 === 1) {
                if ($token->name !== $separator) {
                    throw new ValueError(sprintf('PostgreSQL COPY %s must be an identifier list separated by "%s".', $subject, $separator));
                }

                continue;
            }
            if (!TokenDecoder::isName($token)) {
                throw new ValueError(sprintf('PostgreSQL COPY %s must be a valid identifier.', $subject));
            }
            $names[] = TokenDecoder::name($token);
        }
        if ($tokens !== [] && count($tokens) % 2 === 0) {
            throw new ValueError(sprintf('PostgreSQL COPY %s must not contain an empty component.', $subject));
        }

        return $names;
    }
}
