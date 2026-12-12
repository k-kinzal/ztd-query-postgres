<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Analysis;

use SqlSemantics\Binding\Field;
use SqlSemantics\Nullability;
use SqlSemantics\QualifiedName;
use SqlSemantics\RelationKind;
use SqlSemantics\Schema\ColumnDeclaration;
use SqlSemantics\Schema\TableDeclaration;
use SqlSemantics\Schema\UniqueConstraint;
use SqlSemantics\TypeHint;
use ZtdQuery\Schema\TableDefinition;

/**
 * Describes the session's tables and views to SQL Semantics.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class TableDeclarations
{
    /**
     * The system columns every PostgreSQL table has.
     */
    public const SYSTEM_COLUMNS = ['tableoid', 'xmin', 'cmin', 'xmax', 'cmax', 'ctid'];

    /**
     * Declares a table from its definition.
     */
    public function fromDefinition(string $name, TableDefinition $definition): TableDeclaration
    {
        $notNull = array_fill_keys($definition->notNullColumns, true);
        $primaryKey = array_fill_keys($definition->primaryKeys, true);
        $columns = [];
        foreach ($definition->columns as $column) {
            $columns[] = new ColumnDeclaration(
                $column,
                TypeHint::fromDeclaredType($definition->columnTypes[$column] ?? null, false),
                isset($notNull[$column]) || isset($primaryKey[$column]) ? Nullability::NonNull : Nullability::Nullable,
                hasDefault: isset($definition->columnDefaults[$column]) || isset($definition->identityStrategies[$column]),
                generated: isset($definition->generatedExpressions[$column]),
                primaryKey: isset($primaryKey[$column]),
                autoIncrement: isset($definition->identityStrategies[$column]),
            );
        }
        $unique = [];
        foreach ($definition->uniqueConstraints as $constraint => $constraintColumns) {
            $unique[] = new UniqueConstraint($constraint, $constraintColumns);
        }

        return new TableDeclaration(
            new QualifiedName(null, $name),
            RelationKind::BaseTable,
            $columns,
            implicitColumns: self::SYSTEM_COLUMNS,
            primaryKey: $definition->primaryKeys,
            uniqueConstraints: $unique,
        );
    }

    /**
     * Declares a table known only by the columns of its shadow rows; it may have more.
     *
     * @param list<string> $columns
     */
    public function fromColumns(string $name, array $columns): TableDeclaration
    {
        return new TableDeclaration(
            new QualifiedName(null, $name),
            RelationKind::BaseTable,
            array_map(static fn (string $column): ColumnDeclaration => new ColumnDeclaration($column, TypeHint::unknown()), $columns),
            complete: false,
            implicitColumns: self::SYSTEM_COLUMNS,
        );
    }

    /**
     * Declares a view from the fields its query produces.
     *
     * @param list<Field> $fields
     */
    public function fromViewFields(string $name, array $fields, bool $complete): TableDeclaration
    {
        $columns = [];
        foreach ($fields as $field) {
            if ($field->name === null) {
                $complete = false;

                continue;
            }
            $columns[] = new ColumnDeclaration($field->name, $field->type, $field->nullability);
        }

        return new TableDeclaration(new QualifiedName(null, $name), RelationKind::View, $columns, complete: $complete);
    }
}
