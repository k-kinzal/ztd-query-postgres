<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Value;

/**
 * Normalizes parameterized PostgreSQL CAST target names.
 *
 * @visibility root
 */
final class NativeCastTarget
{
    /**
     * Maps integer aliases while retaining small and big integer widths.
     */
    public static function integer(string $nativeType): string
    {
        $baseType = strtoupper((string) preg_replace('/\(.*\)/', '', $nativeType));

        return match ($baseType) {
            'INT2', 'SMALLINT', 'SMALLSERIAL' => 'SMALLINT',
            'INT8', 'BIGINT', 'BIGSERIAL' => 'BIGINT',
            default => 'INTEGER',
        };
    }

    /**
     * Preserves decimal precision and scale in a NUMERIC target.
     */
    public static function decimal(string $nativeType): string
    {
        $upper = strtoupper($nativeType);
        if (preg_match('/(?:DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*(-?\d+)\s*\)/', $upper, $matches) === 1) {
            return "NUMERIC({$matches[1]},{$matches[2]})";
        }
        if (preg_match('/(?:DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*\)/', $upper, $matches) === 1) {
            return "NUMERIC({$matches[1]},0)";
        }

        return 'NUMERIC';
    }

    /**
     * Preserves the kind and length of a character type.
     *
     * `CHAR` and `CHARACTER` without a length are `CHAR(1)`, as PostgreSQL reads them; `BPCHAR` without a
     * length is blank-padded character data of any length. `NAME` stays `NAME`. Any other name is `TEXT`.
     *
     * @example Keep the blank padding of a fixed-length column
     *     \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('character(10)') // => 'CHAR(10)'
     *     \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::string('character varying(20)') // => 'VARCHAR(20)'
     */
    public static function string(string $nativeType): string
    {
        $upper = strtoupper(trim($nativeType, " \n\r\t\v\x00"));
        $length = preg_match('/\(\s*(\d+)\s*\)/', $upper, $matches) === 1 ? $matches[1] : null;
        $base = (string) preg_replace('/\s+/', ' ', trim((string) preg_replace('/\(.*\)/', '', $upper), " \n\r\t\v\x00"));

        return match ($base) {
            'VARCHAR', 'CHARACTER VARYING', 'CHAR VARYING' => $length === null ? 'VARCHAR' : "VARCHAR($length)",
            'CHAR', 'CHARACTER' => 'CHAR(' . ($length ?? '1') . ')',
            'BPCHAR' => $length === null ? 'BPCHAR' : "CHAR($length)",
            'NAME' => 'NAME',
            default => 'TEXT',
        };
    }

    /**
     * Preserves the precision and the time zone of a time or timestamp type.
     *
     * @param string $base `TIME` or `TIMESTAMP`
     *
     * @example Keep the time zone and the precision
     *     \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('timestamptz(3)', 'TIMESTAMP') // => 'TIMESTAMP(3) WITH TIME ZONE'
     *     \ZtdQuery\Platform\Postgres\Sql\Value\NativeCastTarget::temporal('time without time zone', 'TIME') // => 'TIME'
     */
    public static function temporal(string $nativeType, string $base): string
    {
        $upper = (string) preg_replace('/\s+/', ' ', strtoupper(trim($nativeType, " \n\r\t\v\x00")));
        $precision = preg_match('/\(\s*(\d+)\s*\)/', $upper, $matches) === 1 ? "({$matches[1]})" : '';
        $zoned = str_contains($upper, 'WITH TIME ZONE') || preg_match('/^TIME(?:STAMP)?TZ\b/', $upper) === 1;

        return $base . $precision . ($zoned ? ' WITH TIME ZONE' : '');
    }
}
