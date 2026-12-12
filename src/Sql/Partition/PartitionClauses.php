<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Sql\Partition;

use SqlParser\Lexer\Token;
use SqlParser\Parser\Node;
use SqlSemantics\Binding\TableReference;
use SqlSemantics\Platform\PostgreSql\Statement;
use ZtdQuery\Platform\Postgres\Sql\Analysis\StatementTokens;
use ZtdQuery\Platform\Postgres\Sql\Analysis\TokenDecoder;
use ZtdQuery\Schema\Partition\TablePartitionKey;
use ZtdQuery\Schema\Partition\TablePartitionRelation;
use ZtdQuery\Schema\Partition\TablePartitionStrategy;

/**
 * Reads the partitioning of a `CREATE TABLE`: the key of `PARTITION BY`, and the parent and bound of
 * `PARTITION OF`.
 *
 * A bound becomes the predicate a row of the parent satisfies to belong to the partition: `FROM (a) TO (b)`
 * is `key >= a AND key < b` (row comparisons for a key of several columns, `MINVALUE` and `MAXVALUE`
 * leaving a side open), and `IN (a, b)` is `key IN (a, b)`, with `NULL` matching a NULL key. A hash bound
 * and a default partition have no predicate here.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
final class PartitionClauses
{
    /**
     * Returns the key of `PARTITION BY`, or null when the table is not partitioned or the strategy is unknown.
     */
    public function key(Statement $statement): ?TablePartitionKey
    {
        $spec = (new StatementTokens($statement))->nodes('PartitionSpec')[0] ?? null;
        if ($spec === null) {
            return null;
        }
        $strategy = match (strtolower(self::child($spec, 'ColId')?->tokens()[0]->text ?? '')) {
            'range' => TablePartitionStrategy::Range,
            'list' => TablePartitionStrategy::List,
            'hash' => TablePartitionStrategy::Hash,
            default => null,
        };
        $sql = $statement->toString();
        $expressions = array_map(
            static fn (Node $element): string => StatementTokens::span($element)->slice($sql),
            $spec->find('part_elem'),
        );

        return $strategy === null || $expressions === [] ? null : new TablePartitionKey($strategy, $expressions);
    }

    /**
     * Returns the reference to the parent of `PARTITION OF`, or null.
     */
    public function parent(Statement $statement): ?TableReference
    {
        $create = (new StatementTokens($statement))->statementNode();
        $names = $create === null ? [] : self::children($create, 'qualified_name');
        if (!isset($names[1]) || $create?->name !== 'CreateStmt') {
            return null;
        }
        $span = StatementTokens::span($names[1]);
        foreach ($statement->tableReferences() as $reference) {
            if ($reference->span->equals($span)) {
                return $reference;
            }
        }

        return null;
    }

    /**
     * Returns the relation of a partition to its parent, or null when the bound cannot be read.
     */
    public function relation(Statement $statement, string $parent, TablePartitionKey $key): ?TablePartitionRelation
    {
        $bound = (new StatementTokens($statement))->nodes('PartitionBoundSpec')[0] ?? null;
        if ($bound === null) {
            return null;
        }
        $keywords = array_map(static fn (Token $token): string => $token->name, array_filter($bound->children, static fn ($child): bool => $child instanceof Token));
        if (in_array('DEFAULT', $keywords, true)) {
            return new TablePartitionRelation($parent, null);
        }
        $lists = array_map(fn (Node $list): array => $this->values($statement, $list), self::children($bound, 'expr_list'));
        $predicate = match (true) {
            $key->strategy === TablePartitionStrategy::Range && in_array('FROM', $keywords, true) && count($lists) === 2 => $this->range($key, $lists[0], $lists[1]),
            $key->strategy === TablePartitionStrategy::List && in_array('IN_P', $keywords, true) && count($lists) === 1 => $this->list($key, $lists[0]),
            default => null,
        };

        return $predicate === null ? null : new TablePartitionRelation($parent, $predicate);
    }

    /**
     * Renders the predicate of a range bound, or null when it cannot be.
     *
     * @param list<array{string, ?string}> $lower Value text and its special word (minvalue, maxvalue, null)
     * @param list<array{string, ?string}> $upper
     */
    public function range(TablePartitionKey $key, array $lower, array $upper): ?string
    {
        $from = $this->boundary($key->expressions, $lower, '>=', 'minvalue');
        $to = $this->boundary($key->expressions, $upper, '<', 'maxvalue');
        if ($from === false || $to === false) {
            return null;
        }
        $predicates = array_filter([$from, $to], static fn (?string $predicate): bool => $predicate !== null);

        return $predicates === [] ? 'TRUE' : implode(' AND ', $predicates);
    }

    /**
     * Renders the predicate of a list bound, or null when the key has several columns.
     *
     * @param list<array{string, ?string}> $values
     */
    public function list(TablePartitionKey $key, array $values): ?string
    {
        if (count($key->expressions) !== 1) {
            return null;
        }
        $nonNull = [];
        $hasNull = false;
        foreach ($values as [$text, $word]) {
            if ($word === 'null') {
                $hasNull = true;

                continue;
            }
            $nonNull[] = $text;
        }
        $expression = '(' . $key->expressions[0] . ')';
        $predicate = $nonNull === [] ? null : $expression . ' IN (' . implode(', ', $nonNull) . ')';
        if ($hasNull) {
            $nullPredicate = "$expression IS NULL";
            $predicate = $predicate === null ? $nullPredicate : "($predicate OR $nullPredicate)";
        }

        return $predicate;
    }

    /**
     * Renders one side of a range bound: null when it is open, false when it cannot be rendered.
     *
     * @param list<string> $expressions
     * @param list<array{string, ?string}> $values
     */
    public function boundary(array $expressions, array $values, string $operator, string $unbounded): string|false|null
    {
        if (count($expressions) !== count($values)) {
            return false;
        }
        $special = array_map(static fn (array $value): bool => in_array($value[1], ['minvalue', 'maxvalue'], true), $values);
        if (!in_array(false, $special, true)) {
            foreach ($values as [, $word]) {
                if ($word !== $unbounded) {
                    return false;
                }
            }

            return null;
        }
        if (in_array(true, $special, true)) {
            return false;
        }
        $texts = array_map(static fn (array $value): string => $value[0], $values);
        if (count($expressions) === 1) {
            return '(' . $expressions[0] . ") $operator " . $texts[0];
        }

        return 'ROW(' . implode(', ', $expressions) . ") $operator ROW(" . implode(', ', $texts) . ')';
    }

    /**
     * Reads the values of a bound list: each value's text, and `minvalue`, `maxvalue` or `null` when the
     * value is that word alone.
     *
     * @return list<array{string, ?string}>
     */
    public function values(Statement $statement, Node $list): array
    {
        $sql = $statement->toString();
        $values = [];
        foreach (self::items($list) as $value) {
            $tokens = array_values(array_filter($value->tokens(), static fn (Token $token): bool => $token->text !== ''));
            $word = count($tokens) === 1 && TokenDecoder::isName($tokens[0]) ? TokenDecoder::name($tokens[0]) : null;
            $values[] = [StatementTokens::span($value)->slice($sql), in_array($word, ['minvalue', 'maxvalue', 'null'], true) ? $word : null];
        }

        return $values;
    }

    /**
     * Flattens the left-recursive `expr_list` into its expressions, in text order.
     *
     * @return list<Node>
     */
    public static function items(Node $list): array
    {
        $items = [];
        foreach ($list->children as $child) {
            if ($child instanceof Node && $child->name === 'expr_list') {
                array_push($items, ...self::items($child));
            } elseif ($child instanceof Node && $child->name === 'a_expr') {
                $items[] = $child;
            }
        }

        return $items;
    }

    /**
     * Returns the first child of the node with the grammar symbol, or null when there is none.
     */
    public static function child(Node $node, string $name): ?Node
    {
        return self::children($node, $name)[0] ?? null;
    }

    /**
     * @return list<Node>
     */
    public static function children(Node $node, string $name): array
    {
        return array_values(array_filter(
            $node->children,
            static fn (Node|Token $child): bool => $child instanceof Node && $child->name === $name,
        ));
    }
}
