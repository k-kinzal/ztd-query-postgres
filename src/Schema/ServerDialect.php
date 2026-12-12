<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Schema;

use SqlSemantics\Platform\PostgreSql\Contract\SearchPath;
use ZtdQuery\Connection\ConnectionInterface;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;

/**
 * Reads how a server parses and resolves SQL: the grammar release that matches its major version, and
 * the schemas of its search path.
 *
 * A server older than 17 is read with the 16 grammar, any other with the 17 grammar. An unreadable or
 * empty search path falls back to `public`.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class ServerDialect
{
    /**
     * Returns an analyzer that reads statements as the server does.
     */
    public function analyzer(ConnectionInterface $connection): PgSqlStatementAnalyzer
    {
        return new PgSqlStatementAnalyzer($this->grammarVersion($connection), $this->searchPath($connection));
    }

    /**
     * Returns the grammar release for the server's version, or null when it cannot be read.
     */
    public function grammarVersion(ConnectionInterface $connection): ?string
    {
        $statement = $connection->query("SELECT current_setting('server_version_num') AS version");
        $version = $statement === false ? null : ($statement->fetchAll()[0]['version'] ?? null);
        if (!is_numeric($version)) {
            return null;
        }

        return (int) $version < 170000 ? 'pg-16.6' : 'pg-17.2';
    }

    /**
     * Returns the schemas of the server's search path, in order, or null when there are none.
     */
    public function searchPath(ConnectionInterface $connection): ?SearchPath
    {
        $statement = $connection->query(
            'SELECT s.name FROM unnest(current_schemas(false)) WITH ORDINALITY AS s(name, position) ORDER BY s.position',
        );
        $schemas = [];
        foreach ($statement === false ? [] : $statement->fetchAll() as $row) {
            $name = $row['name'] ?? null;
            if (is_string($name) && $name !== '') {
                $schemas[] = $name;
            }
        }

        return $schemas === [] ? null : new SearchPath(...$schemas);
    }
}
