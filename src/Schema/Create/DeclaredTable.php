<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema\Create;

use SqlSemantics\Nullability;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Schema\ColumnDeclaration;
use SqlSemantics\Schema\ForeignKeyConstraint;
use SqlSemantics\Schema\ReferentialAction as DeclaredAction;
use SqlSemantics\Schema\TableDeclaration;
use ZtdQuery\Platform\Postgres\Schema\PgSqlColumnTypeMapper;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Platform\Postgres\Sql\Partition\PartitionClauses;
use ZtdQuery\Schema\Key\ForeignKeyDefinition;
use ZtdQuery\Schema\Key\IdentityGenerationStrategy;
use ZtdQuery\Schema\Key\ReferentialAction;
use ZtdQuery\Schema\TableDefinition;

/**
 * Builds the definition of a table from the declaration SQL Semantics reads in its `CREATE TABLE`.
 *
 * Declared types are upper-cased unless a part is quoted, as ZTD casts values to them. A column filled
 * by a sequence (`serial`, an identity column, or a `nextval(...)` default) gets identity values instead
 * of a default.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class DeclaredTable
{
    /**
     * Returns the definition, or null when the table declares no column.
     */
    public function definition(TableDeclaration $declaration, Statement $statement): ?TableDefinition
    {
        if ($declaration->columns === []) {
            return null;
        }
        $tokens = new StatementTokens($statement);
        $sql = $statement->toString();
        $columns = [];
        $types = [];
        $typed = [];
        $notNull = [];
        $defaults = [];
        $identities = [];
        $generated = [];
        foreach ($declaration->columns as $column) {
            $name = $column->name;
            $columns[] = $name;
            $declared = $column->type->declaredType ?? 'TEXT';
            $type = str_contains($declared, '"') ? $declared : strtoupper($declared);
            $types[$name] = $type;
            $typed[$name] = (new PgSqlColumnTypeMapper())->map($type);
            if ($column->nullability === Nullability::NonNull || in_array($name, $declaration->primaryKey, true)) {
                $notNull[] = $name;
            }
            $sequence = $column->autoIncrement || $this->callsNextval($column, $tokens);
            if ($sequence) {
                $identities[$name] = IdentityGenerationStrategy::Sequence;
            } elseif ($column->defaultSpan !== null) {
                $defaults[$name] = $column->defaultSpan->slice($sql);
            }
            if ($column->generatedSpan !== null && !$sequence) {
                $generated[$name] = $tokens->parenthesized($column->generatedSpan)->slice($sql);
            }
        }

        return new TableDefinition(
            $columns,
            $types,
            $declaration->primaryKey,
            $notNull,
            $this->uniqueConstraints($declaration),
            $typed,
            $defaults,
            $identities,
            $generated,
            $this->foreignKeys($declaration->foreignKeys),
            partitionKey: (new PartitionClauses())->key($statement),
            checkConstraints: (new CheckConstraints())->of($declaration, $statement),
        );
    }

    /**
     * Reports whether a column's default draws from a sequence: `nextval(...)`.
     */
    public function callsNextval(ColumnDeclaration $column, StatementTokens $tokens): bool
    {
        if ($column->defaultSpan === null) {
            return false;
        }
        foreach ($tokens->within($column->defaultSpan) as $token) {
            if ($token->name === '(') {
                continue;
            }

            return TokenDecoder::isName($token) && TokenDecoder::name($token) === 'nextval';
        }

        return false;
    }

    /**
     * Names unique constraints as ZTD names them: `<column>_UNIQUE` for a column's own `UNIQUE`, the
     * constraint name when there is one, `unique_<n>` otherwise. A constraint on the primary key is left out.
     *
     * @return array<string, list<string>>
     */
    public function uniqueConstraints(TableDeclaration $declaration): array
    {
        $constraints = [];
        $index = 0;
        foreach ($declaration->uniqueConstraints as $constraint) {
            if ($constraint->columns === $declaration->primaryKey) {
                continue;
            }
            $single = count($constraint->columns) === 1 ? $constraint->columns[0] : null;
            $inline = $single !== null && $constraint->name === null && $this->declaresUnique($declaration, $single);
            $name = match (true) {
                $inline => $single . '_UNIQUE',
                $constraint->name !== null => $constraint->name,
                default => 'unique_' . $index++,
            };
            $constraints[$name] = $constraint->columns;
        }

        return $constraints;
    }

    /**
     * Converts declared foreign keys, naming unnamed ones `foreign_<n>`.
     *
     * @param list<ForeignKeyConstraint> $constraints
     *
     * @return array<string, ForeignKeyDefinition>
     */
    public function foreignKeys(array $constraints): array
    {
        $foreignKeys = [];
        foreach ($constraints as $constraint) {
            if ($constraint->columns === []) {
                continue;
            }
            $name = $constraint->name ?? sprintf('foreign_%d', count($foreignKeys));
            $foreignKeys[$name] = new ForeignKeyDefinition(
                $constraint->columns,
                $constraint->referencedTable->name,
                $constraint->referencedColumns,
                self::action($constraint->onDelete),
                self::action($constraint->onUpdate),
                $constraint->deferrable && $constraint->initiallyDeferred,
            );
        }

        return $foreignKeys;
    }

    /**
     * Converts a declared referential action.
     */
    public static function action(?DeclaredAction $action): ReferentialAction
    {
        return match ($action) {
            DeclaredAction::Cascade => ReferentialAction::Cascade,
            DeclaredAction::Restrict => ReferentialAction::Restrict,
            DeclaredAction::SetNull => ReferentialAction::SetNull,
            DeclaredAction::SetDefault => ReferentialAction::SetDefault,
            DeclaredAction::NoAction, null => ReferentialAction::NoAction,
        };
    }

    /**
     * Tells whether the table declares a UNIQUE key over exactly the columns.
     */
    public function declaresUnique(TableDeclaration $declaration, string $column): bool
    {
        foreach ($declaration->columns as $declared) {
            if ($declared->name === $column) {
                return $declared->unique;
            }
        }

        return false;
    }
}
