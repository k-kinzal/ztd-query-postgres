<?php

declare(strict_types=1);

namespace Container;

/**
 * Defines the PostgreSQL 17 server used by database consumers.
 *
 * The pinned image is the current 17 patch. The grammar identifier stays on
 * `pg-17.2`, the release the SQL catalogs were built from.
 *
 * @example Inspect the pinned server image without starting Docker
 *     $container = new \Container\PostgreSql17Container();
 *     assert($container->image() === 'postgres:17.12');
 */
final class PostgreSql17Container extends PostgreSqlContainer
{
    protected static $IMAGE = 'postgres:17.12';

    /**
     * Returns the grammar catalog id for this server series.
     *
     * The image tag moves with the patch release. The catalogs do not, so a
     * consumer that asks this container for a grammar still receives `pg-17.2`.
     *
     * @return string Grammar identifier `pg-17.2`
     */
    public static function getGrammarVersion(): string
    {
        return 'pg-17.2';
    }
}
