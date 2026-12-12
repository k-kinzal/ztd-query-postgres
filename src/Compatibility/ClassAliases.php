<?php

declare(strict_types=1);

use Composer\Autoload\ClassLoader;

/**
 * Former public names of classes moved into responsibility namespaces.
 *
 * A former name becomes an alias as soon as either name is autoloaded, so a
 * parameter or return type declared with a former name accepts the relocated
 * class while no implementation is loaded during Composer bootstrap.
 *
 * @var array<class-string, string>
 */
$formerNames = [
    ZtdQuery\Platform\Postgres\Connection\Copy\PgSqlCopySupport::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlCopySupport',
    ZtdQuery\Platform\Postgres\Connection\PgSqlErrorClassifier::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlErrorClassifier',
    ZtdQuery\Platform\Postgres\Connection\Parameter\PgSqlPdoParameterBindingCompiler::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlPdoParameterBindingCompiler',
    ZtdQuery\Platform\Postgres\Connection\Result\PgSqlPdoResultColumnTypeResolver::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlPdoResultColumnTypeResolver',
    ZtdQuery\Platform\Postgres\Rewrite\GeneratedColumn\PgSqlGeneratedColumnProjector::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlGeneratedColumnProjector',
    ZtdQuery\Platform\Postgres\Rewrite\Partition\PgSqlPartitionPredicateRenderer::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlPartitionPredicateRenderer',
    ZtdQuery\Platform\Postgres\Rewrite\PgSqlQueryGuard::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlQueryGuard',
    ZtdQuery\Platform\Postgres\Rewrite\PgSqlRewriter::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlRewriter',
    ZtdQuery\Platform\Postgres\Schema\Partition\PgSqlPartitionReflector::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlPartitionReflector',
    ZtdQuery\Platform\Postgres\Schema\PgSqlColumnTypeMapper::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlColumnTypeMapper',
    ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaParser::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlSchemaParser',
    ZtdQuery\Platform\Postgres\Schema\PgSqlSchemaReflector::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlSchemaReflector',
    ZtdQuery\Platform\Postgres\Schema\View\PgSqlViewDefinitionParser::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlViewDefinitionParser',
    ZtdQuery\Platform\Postgres\Sql\Conflict\PgSqlConflictTarget::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlConflictTarget',
    ZtdQuery\Platform\Postgres\Sql\PgSqlIdentifierQuoter::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlIdentifierQuoter',
    ZtdQuery\Platform\Postgres\Sql\Transaction\PgSqlTransactionStatementParser::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlTransactionStatementParser',
    ZtdQuery\Platform\Postgres\Sql\Value\PgSqlCastRenderer::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlCastRenderer',
    ZtdQuery\Platform\Postgres\Sql\Value\PgSqlValueRenderer::class => 'ZtdQuery\\Platform\\Postgres\\PgSqlValueRenderer',
];
$currentNames = array_flip($formerNames);

spl_autoload_register(static function (string $class) use ($formerNames, $currentNames): void {
    $current = $currentNames[$class] ?? $class;
    $former = $formerNames[$current] ?? null;
    if ($former === null) {
        return;
    }
    if (!class_exists($current, false)) {
        foreach (ClassLoader::getRegisteredLoaders() as $loader) {
            if ($loader->loadClass($current) === true) {
                break;
            }
        }
    }
    if (class_exists($current, false) && !class_exists($former, false)) {
        class_alias($current, $former);
    }
}, true, true);
