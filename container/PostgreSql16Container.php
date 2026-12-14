<?php

declare(strict_types=1);

namespace Container;

/**
 * Defines the PostgreSQL 16 server used by database consumers.
 *
 * The pinned image is the current 16 patch. The grammar identifier stays on
 * `pg-16.6`, the release the SQL catalogs were built from.
 *
 * @example Inspect the pinned server image without starting Docker
 *     $container = new \Container\PostgreSql16Container();
 *     assert($container->image() === 'postgres:16.16');
 */
final class PostgreSql16Container extends PostgreSqlContainer
{
    protected static $IMAGE = 'postgres:16.16';

    /**
     * Returns the grammar catalog id for this server series.
     *
     * The image tag moves with the patch release. The catalogs do not, so a
     * consumer that asks this container for a grammar still receives `pg-16.6`.
     *
     * @return string Grammar identifier `pg-16.6`
     */
    public static function getGrammarVersion(): string
    {
        return 'pg-16.6';
    }
}
