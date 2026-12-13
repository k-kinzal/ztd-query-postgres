<?php

declare(strict_types=1);

namespace Container;

/**
 * Defines the MySQL 8.4 server used by database consumers.
 *
 * The pinned image is the current 8.4 patch. The grammar identifier stays on
 * `mysql-8.4.7`, the release the SQL catalogs were built from.
 *
 * @example Inspect the pinned server image without starting Docker
 *     $container = new \Container\MySql84Container();
 *     assert($container->image() === 'container-registry.oracle.com/mysql/community-server:8.4.13');
 */
final class MySql84Container extends MySqlContainer
{
    protected static $IMAGE = 'container-registry.oracle.com/mysql/community-server:8.4.13';

    /**
     * Returns the grammar catalog id for this server series.
     *
     * The image tag moves with the patch release. The catalogs do not, so a
     * consumer that asks this container for a grammar still receives `mysql-8.4.7`.
     *
     * @return string Grammar identifier `mysql-8.4.7`
     */
    public static function getGrammarVersion(): string
    {
        return 'mysql-8.4.7';
    }
}
