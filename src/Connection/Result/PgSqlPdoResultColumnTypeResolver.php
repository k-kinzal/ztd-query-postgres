<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Connection\Result;

use ZtdQuery\Platform\Postgres\Schema\PgSqlColumnTypeMapper;
use ZtdQuery\Platform\ResultColumnTypeResolver;
use ZtdQuery\Schema\ColumnDeclaration;

/**
 * Pdo result column type resolver for PostgreSQL queries.
 */
final class PgSqlPdoResultColumnTypeResolver implements ResultColumnTypeResolver
{
    /**
     * Maps PostgreSQL result metadata to the portable column type contract.
     *
     * pdo_pgsql reports the type modifier of a column as its `precision`; it is written back into the type
     * name, so that a table created from a result keeps the lengths, precisions and scales of its columns.
     */
    public function resolve(array $metadata): ColumnDeclaration
    {
        $nativeType = $metadata['native_type'] ?? '';
        if (!is_string($nativeType)) {
            return (new PgSqlColumnTypeMapper())->map('');
        }
        $array = str_starts_with($nativeType, '_');
        if ($array) {
            $nativeType = substr($nativeType, 1);
        }

        $typeModifier = $metadata['precision'] ?? null;
        if (is_int($typeModifier) && !str_contains($nativeType, '(')) {
            $nativeType = $this->modified($nativeType, $typeModifier);
        }

        return (new PgSqlColumnTypeMapper())->map($array ? $nativeType . '[]' : $nativeType);
    }

    /**
     * Writes a type modifier into the name of the type it modifies, as PostgreSQL encodes it.
     *
     * Character types store their length plus four, `numeric` its precision and scale packed into one
     * integer plus four, and bit strings and time types the length or precision itself. A modifier of
     * another type, or one meaning that the type has none, leaves the name as it is.
     *
     * @example Restore the length of a bit string and the scale of a numeric
     *     $resolver = new \ZtdQuery\Platform\Postgres\Connection\Result\PgSqlPdoResultColumnTypeResolver();
     *     $resolver->modified('bit', 8) // => 'BIT(8)'
     *     $resolver->modified('numeric', 393222) // => 'NUMERIC(6,2)'
     */
    public function modified(string $nativeType, int $typeModifier): string
    {
        $type = strtoupper($nativeType);
        $packed = $typeModifier - 4;

        return match (true) {
            $type === 'VARCHAR' && $typeModifier > 4 => "VARCHAR($packed)",
            $type === 'BPCHAR' && $typeModifier > 4 => "CHAR($packed)",
            ($type === 'BIT' || $type === 'VARBIT') && $typeModifier > 0 => "$type($typeModifier)",
            $type === 'NUMERIC' && $typeModifier >= 4 => sprintf('NUMERIC(%d,%d)', ($packed >> 16) & 0xFFFF, (($packed & 0x7FF) ^ 0x400) - 0x400),
            in_array($type, ['TIME', 'TIMETZ', 'TIMESTAMP', 'TIMESTAMPTZ'], true) && $typeModifier >= 0 && $typeModifier <= 6 => "$type($typeModifier)",
            default => $nativeType,
        };
    }
}
