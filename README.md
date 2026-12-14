# ZTD Query PostgreSQL

[![Packagist Downloads](https://img.shields.io/packagist/dt/k-kinzal/ztd-query-postgres.svg?label=Packagist)](https://packagist.org/packages/k-kinzal/ztd-query-postgres)
[![PHP Version](https://img.shields.io/badge/PHP-8.1%2B-blue.svg)](https://www.php.net/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docs](https://img.shields.io/badge/docs-ztd--query--postgres-0969da?logo=php&logoColor=white)](https://k-kinzal.github.io/ztd-query-php/k-kinzal/ztd-query-postgres/)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/k-kinzal/ztd-query-php)

ZTD Query is a Zero Table Dependency testing library for PHP: it runs the SQL of an application on a real database engine without reading or writing any physical table. Before a query reaches the database, every table it references is replaced by a CTE holding the rows the test has written, and every INSERT, UPDATE, and DELETE is turned into a SELECT whose result is kept in the session, so later queries see the change. Tests therefore need no migrations, seeding, or cleanup, and they can run in parallel against one empty database. This package is the PostgreSQL platform: it reads PostgreSQL statements, rewrites them, and keeps track of the tables the session defines. Use it through the PDO adapter.

## Requirements

- PHP 8.1+
- PostgreSQL 16–17

## Installation

With PDO:

```bash
composer require --dev k-kinzal/ztd-query-pdo-adapter k-kinzal/ztd-query-postgres
```

## Usage

`ZtdPdo` extends `PDO`, so it can be passed wherever the application expects a PDO connection. Tables are created and filled through the same connection; they exist only in the session.

```php
use PDO;
use PHPUnit\Framework\TestCase;
use ZtdQuery\Adapter\Pdo\ZtdPdo;

final class UserQueryTest extends TestCase
{
    public function testSelectsActiveUsers(): void
    {
        $pdo = new ZtdPdo('pgsql:host=127.0.0.1;dbname=test', 'test', 'test');
        $pdo->exec('CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN NOT NULL)');
        $pdo->exec("INSERT INTO users (id, name, active) VALUES (1, 'Alice', TRUE), (2, 'Bob', FALSE)");

        $statement = $pdo->prepare('SELECT name FROM users WHERE active ORDER BY id');
        $statement->execute();

        self::assertSame(['Alice'], $statement->fetchAll(PDO::FETCH_COLUMN));
    }
}
```

`ZtdPdo::fromPdo($pdo)` wraps an existing connection instead of opening a new one, and `disableZtd()` and `enableZtd()` switch between the physical database and the session.

## Configuration

```php
use ZtdQuery\Adapter\Pdo\ZtdPdo;
use ZtdQuery\Config\UnknownSchemaBehavior;
use ZtdQuery\Config\UnsupportedSqlBehavior;
use ZtdQuery\Config\ZtdConfig;

$config = new ZtdConfig(
    // Unsupported statements: Exception (default), Notice, or Ignore
    unsupportedBehavior: UnsupportedSqlBehavior::Exception,

    // Tables the session does not know: Passthrough to the database (default), or Exception
    unknownSchemaBehavior: UnknownSchemaBehavior::Exception,

    // Per-statement overrides of unsupportedBehavior; the first matching rule wins
    behaviorRules: [
        'CREATE INDEX' => UnsupportedSqlBehavior::Ignore,       // case-insensitive prefix
        '/^SET\s+/i' => UnsupportedSqlBehavior::Notice,          // regular expression
    ],
);

$pdo = new ZtdPdo($dsn, $user, $password, config: $config);
```

`Ignore` skips the statement, `Notice` skips it and raises a PHP notice, and `Exception` throws an exception.

## SQL Support

| Statement | PostgreSQL |
|-----------|------------|
| SELECT, including joins, grouping, set operations, subqueries, CTEs, recursive CTEs, and window functions | Supported |
| INSERT with VALUES or SELECT | Supported |
| Upsert | `ON CONFLICT` |
| UPDATE and DELETE | Supported, including `UPDATE ... FROM` and `DELETE ... USING` |
| MERGE | Supported, except `WHEN NOT MATCHED BY SOURCE` |
| `RETURNING` | Columns of the written table, qualified, aliased, or `*` |
| TRUNCATE | Supported |
| CREATE TABLE, DROP TABLE | Supported |
| ALTER TABLE | Unsupported |
| BEGIN, COMMIT (END), ROLLBACK (ABORT), SAVEPOINT | Applied to the session: ROLLBACK discards the writes made since BEGIN |
| Data-modifying `WITH`, `WHERE CURRENT OF`, two-phase commit | Unsupported |
| Views, indexes, routines, triggers, SET, and server or user administration | Unsupported |

Unsupported statements are handled as configured by `unsupportedBehavior`.

A write that gives a `GENERATED ALWAYS AS IDENTITY` column a value is refused as PostgreSQL refuses it (SQLSTATE `428C9`), unless an INSERT says `OVERRIDING SYSTEM VALUE`; `OVERRIDING USER VALUE` numbers the identity columns whatever the INSERT writes into them. See [Identity Columns](docs/spec.md#identity-columns).

ZTD reads every statement with the PostgreSQL grammar of the server's major version, and resolves names with the server's search path as it is when the session starts. With PDO, ZTD reads `?` as a placeholder exactly where PDO does: in `prepare()`, and in `query()` when `ATTR_EMULATE_PREPARES` is off. There, write the jsonb operators `?`, `?|` and `?&` as `??`, `??|` and `??&`, as you would without ZTD. In `exec()`, and in `query()` with emulated prepares, write them as PostgreSQL does. The full specification is in [docs/spec.md](docs/spec.md).

## License

MIT License. See [LICENSE](LICENSE) for details.
