<?php

declare(strict_types=1);

namespace Tests\Fake;

use LogicException;
use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlParser\PostgreSql\PostgreSqlParser;
use SqlSemantics\AnalysisContext;
use SqlSemantics\Platform\PostgreSql\Statement;
use SqlSemantics\Schema\SchemaEffect;
use SqlSemantics\Schema\TableDeclaration;
use ZtdQuery\Platform\Postgres\Rewrite\Analysis\SessionCatalog;
use ZtdQuery\Platform\Postgres\Sql\Analysis\PgSqlStatementAnalyzer;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Schema\ColumnDeclaration;
use ZtdQuery\Schema\ColumnTypeFamily;
use ZtdQuery\Schema\TableDefinition;
use ZtdQuery\Schema\TableDefinitionRegistry;
use ZtdQuery\Schema\ViewDefinitionSet;
use ZtdQuery\Shadow\ShadowStore;

/**
 * Analyzes SQL the way ZTD does before it hands a statement to a rewriter or a resolver.
 */
final class AnalyzedSql
{
    /**
     * Returns the analysis of one statement without a session, read with a grammar release, the latest when null.
     *
     * @throws LogicException When the SQL is not one PostgreSQL statement.
     */
    public static function statement(string $sql, ?string $grammarVersion = null): Statement
    {
        return (new PgSqlStatementAnalyzer($grammarVersion))->analyze($sql) ?? throw new LogicException('Not one PostgreSQL statement: ' . $sql);
    }

    /**
     * Returns the analysis of one statement against the tables a session declares.
     *
     * @throws LogicException When the SQL is not one PostgreSQL statement.
     */
    public static function against(string $sql, TableDefinitionRegistry $registry, ?ShadowStore $store = null): Statement
    {
        return (new PgSqlStatementAnalyzer())->analyze($sql, self::context($registry, $store)) ?? throw new LogicException('Not one PostgreSQL statement: ' . $sql);
    }

    /**
     * Returns the context SQL Semantics analyzes statements in, for a session declaring the tables.
     */
    public static function context(TableDefinitionRegistry $registry, ?ShadowStore $store = null): ?AnalysisContext
    {
        return (new SessionCatalog(new PgSqlStatementAnalyzer(), $registry, $store ?? new ShadowStore(), new ViewDefinitionSet()))->context();
    }

    /**
     * Returns the analysis of one statement against a session holding `users (id INTEGER PRIMARY KEY, name TEXT)`.
     *
     * @throws LogicException When the SQL is not one PostgreSQL statement.
     */
    public static function onUsers(string $sql): Statement
    {
        return self::against($sql, self::users());
    }

    /**
     * Returns a registry declaring `users (id INTEGER PRIMARY KEY, name TEXT)`.
     */
    public static function users(): TableDefinitionRegistry
    {
        $registry = new TableDefinitionRegistry();
        $registry->register('users', new TableDefinition(
            ['id', 'name'],
            ['id' => 'INTEGER', 'name' => 'TEXT'],
            ['id'],
            ['id'],
            [],
            ['id' => new ColumnDeclaration(ColumnTypeFamily::INTEGER, 'INTEGER'), 'name' => new ColumnDeclaration(ColumnTypeFamily::TEXT, 'TEXT')],
        ));

        return $registry;
    }

    /**
     * Returns the grammar node of the statement one SQL text holds.
     *
     * @throws LogicException When the SQL is not one PostgreSQL statement.
     */
    public static function statementNode(string $sql): Node
    {
        return (new StatementTokens(self::statement($sql)))->statementNode() ?? throw new LogicException('No statement node: ' . $sql);
    }

    /**
     * Returns the first token the PostgreSQL lexer reads from a text.
     *
     * @throws LogicException When the text holds no token.
     */
    public static function token(string $text): Token
    {
        foreach ((new PostgreSqlParser())->tokenize($text) as $token) {
            if ($token->text !== '') {
                return $token;
            }
        }

        throw new LogicException('No token: ' . $text);
    }

    /**
     * Returns the table a `CREATE TABLE` declares, read without a session.
     *
     * @throws LogicException When the statement declares no table.
     */
    public static function declaration(string $sql): TableDeclaration
    {
        $declaration = self::statement($sql)->schemaEffects()[0]->declaration ?? null;
        if ($declaration === null) {
            throw new LogicException('No table declared: ' . $sql);
        }

        return $declaration;
    }

    /**
     * Returns the schema effects of a statement that has some.
     *
     * @throws LogicException When the statement changes no schema object.
     * @return non-empty-list<SchemaEffect>
     */
    public static function drops(Statement $statement): array
    {
        $effects = $statement->schemaEffects();
        if ($effects === []) {
            throw new LogicException('No schema effect: ' . $statement->toString());
        }

        return $effects;
    }
}
