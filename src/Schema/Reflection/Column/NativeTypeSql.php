<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema\Reflection\Column;

/**
 * Native type sql operations for PostgreSQL column.
 *
 * @visibility root
 */
final class NativeTypeSql
{
    /**
     * @template T
     * @param array<string, T> $col
     */
    public function buildTypeSql(string $dataType, string $udtName, array $col): string
    {
        return match ($dataType) {
            'CHARACTER VARYING' => $this->buildVarcharType($col),
            'CHARACTER' => $this->buildCharType($col),
            'BIT', 'BIT VARYING' => $this->buildBitType($dataType, $col),
            'NUMERIC' => $this->buildNumericType($col),
            'TIMESTAMP WITHOUT TIME ZONE' => $this->buildTemporalType('TIMESTAMP', $col),
            'TIMESTAMP WITH TIME ZONE' => $this->buildTemporalType('TIMESTAMPTZ', $col),
            'TIME WITHOUT TIME ZONE' => $this->buildTemporalType('TIME', $col),
            'TIME WITH TIME ZONE' => $this->buildTemporalType('TIMETZ', $col),
            'USER-DEFINED' => $this->resolveUserDefinedType($udtName),
            'ARRAY' => $this->resolveArrayType($udtName),
            default => $dataType,
        };
    }

    /**
     * @template T
     * @param array<string, T> $col
     */
    public function buildVarcharType(array $col): string
    {
        $maxLen = $col['character_maximum_length'] ?? null;
        if (is_int($maxLen) || (is_string($maxLen) && ctype_digit($maxLen))) {
            return "VARCHAR($maxLen)";
        }

        return 'VARCHAR';
    }

    /**
     * @template T
     * @param array<string, T> $col
     */
    public function buildCharType(array $col): string
    {
        $maxLen = $col['character_maximum_length'] ?? null;
        if (is_int($maxLen) || (is_string($maxLen) && ctype_digit($maxLen))) {
            return "CHAR($maxLen)";
        }

        return 'BPCHAR';
    }

    /**
     * Writes a time or timestamp type with the precision it was declared with; six digits, the default, is
     * left unwritten.
     *
     * @template T
     * @param string $type `TIME`, `TIMETZ`, `TIMESTAMP` or `TIMESTAMPTZ`
     * @param array<string, T> $col
     */
    public function buildTemporalType(string $type, array $col): string
    {
        $precision = $col['datetime_precision'] ?? null;
        if ((is_int($precision) || (is_string($precision) && ctype_digit($precision))) && (int) $precision < 6) {
            return $type . '(' . (int) $precision . ')';
        }

        return $type;
    }

    /**
     * @template T
     * @param array<string, T> $col
     */
    public function buildBitType(string $dataType, array $col): string
    {
        $maxLen = $col['character_maximum_length'] ?? null;
        if (is_int($maxLen) || (is_string($maxLen) && ctype_digit($maxLen))) {
            return "$dataType($maxLen)";
        }

        return $dataType;
    }

    /**
     * @template T
     * @param array<string, T> $col
     */
    public function buildNumericType(array $col): string
    {
        $precision = $col['numeric_precision'] ?? null;
        $scale = $col['numeric_scale'] ?? null;

        if ($precision !== null && $scale !== null) {
            $p = is_int($precision) ? $precision : (is_string($precision) ? (int) $precision : 0);
            $s = is_int($scale) ? $scale : (is_string($scale) ? (int) $scale : 0);

            return "NUMERIC($p,$s)";
        }
        if ($precision !== null) {
            $p = is_int($precision) ? $precision : (is_string($precision) ? (int) $precision : 0);

            return "NUMERIC($p)";
        }

        return 'NUMERIC';
    }

    /**
     * Resolve user defined type.
     */
    public function resolveUserDefinedType(string $udtName): string
    {
        return match ($udtName) {
            'CITEXT' => 'CITEXT',
            'HSTORE' => 'HSTORE',
            'LTREE' => 'LTREE',
            default => $udtName !== '' ? $udtName : 'TEXT',
        };
    }

    /**
     * Resolve array type.
     */
    public function resolveArrayType(string $udtName): string
    {
        if (str_starts_with($udtName, '_')) {
            $baseType = strtoupper(substr($udtName, 1));

            return $baseType . '[]';
        }

        return $udtName . '[]';
    }
}
