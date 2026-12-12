<?php

declare(strict_types=1);

namespace Tests\Fake;

use ZtdQuery\Connection\ConnectionInterface;
use ZtdQuery\Connection\StatementInterface;
use ZtdQuery\Platform\ResultColumnTypeResolver;

/**
 * A connection whose every query returns the same rows, or fails when there are none to return.
 *
 */
final class RowsConnection implements ConnectionInterface, StatementInterface
{
    /**
     * @param list<array<string, string>>|null $rows The rows every query returns; null makes every query fail.
     */
    public function __construct(private ?array $rows)
    {
    }

    /**
     * Returns this statement, or false when the connection has no rows to return.
     */
    public function query(string $sql): StatementInterface|false
    {
        return $this->rows === null ? false : $this;
    }

    /**
     * Reports success without doing anything.
     */
    public function execute(?array $params = null): bool
    {
        return true;
    }

    /**
     * Returns the rows the connection was made with.
     */
    public function fetchAll(): array
    {
        return $this->rows ?? [];
    }

    /**
     * Returns no result columns.
     */
    public function resultColumns(ResultColumnTypeResolver $typeResolver): array
    {
        return [];
    }

    /**
     * Reports that no row was affected.
     */
    public function rowCount(): int
    {
        return 0;
    }
}
