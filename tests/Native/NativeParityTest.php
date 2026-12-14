<?php

declare(strict_types=1);

namespace Tests\Native;

use Container\Endpoint;
use Container\PostgreSqlRelease;
use Fuzz\Target\BehaviorTarget;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Large;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use Testcontainers\Testcontainers;

/**
 * Replays statements against a PostgreSQL server and ZTD over the same fixtures, through the fuzz behavior target.
 *
 * The server is the oracle. The suite needs Docker, so it is run by path rather than as part of the unit suite.
 */
#[CoversNothing]
#[Large]
#[RequiresPhpExtension('pdo_pgsql')]
final class NativeParityTest extends TestCase
{
    /**
     * Statements a PostgreSQL server and ZTD must agree on, over the same fixtures: the same rows, affected count or
     * rejection, the same tables left behind, and the physical database unchanged. A statement of a kind ZTD does not
     * simulate (#496 #817 #911 #976 #1171 #1251 #1296 #1389) agrees when ZTD refuses it for its kind and leaves every
     * table as the fixtures left it, whatever the server does with it.
     *
     * @return iterable<string, array{string}>
     */
    public static function providerStatements(): iterable
    {
        yield '#496 CREATE EVENT TRIGGER refused for its kind' => ['CREATE EVENT TRIGGER _sqlfaker_identifier ON COLUMN EXECUTE FUNCTION _sqlfaker_identifier ( )'];
        yield '#817 ALTER ROLE refused for its kind' => ['ALTER ROLE CURRENT_ROLE USER CURRENT_ROLE'];
        yield '#911 CREATE DOMAIN refused for its kind where PostgreSQL creates it' => ['CREATE DOMAIN _sqlfaker_identifier INT ARRAY NULL'];
        yield '#976 ALTER TRIGGER refused for its kind' => ['ALTER TRIGGER _sqlfaker_identifier ON _sqlfaker_identifier DEPENDS ON EXTENSION _sqlfaker_identifier'];
        yield '#1171 CREATE ASSERTION refused for its kind' => ['CREATE ASSERTION _sqlfaker_identifier CHECK ( DEFAULT IS NOT UNKNOWN )'];
        yield '#1251 CREATE RULE refused for its kind' => ['CREATE RULE _sqlfaker_identifier AS ON DELETE TO _sqlfaker_identifier DO NOTHING'];
        yield '#1296 CREATE SCHEMA refused for its kind' => ['CREATE SCHEMA WRAPPER'];
        yield '#1389 CREATE SCHEMA refused for its kind' => ['CREATE SCHEMA DETACH'];
    }

    /**
     * Runs one statement on the server and through ZTD, and fails on the first difference the target reports.
     *
     * @param string $sql The statement to replay.
     * @return void Nothing; the target throws on a difference.
     */
    #[DataProvider('providerStatements')]
    public function testZtdAgreesWithPostgreSql(string $sql): void
    {
        $endpoint = Testcontainers::run(PostgreSqlRelease::fromEnvironment())->getData(Endpoint::class);

        (new BehaviorTarget($endpoint->dsn()))->verify($sql, '');

        $this->addToAssertionCount(1);
    }
}
