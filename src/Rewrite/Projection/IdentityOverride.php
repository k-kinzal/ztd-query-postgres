<?php

declare(strict_types=1);

namespace ZtdQuery\Platform\Postgres\Rewrite\Projection;

/**
 * What an INSERT's `OVERRIDING ... VALUE` clause overrides.
 *
 * `OVERRIDING SYSTEM VALUE` lets the INSERT give a `GENERATED ALWAYS` identity column the value it writes;
 * `OVERRIDING USER VALUE` drops the values it writes into identity columns, so the database numbers them.
 *
 * @visibility ZtdQuery\Platform\Postgres
 */
enum IdentityOverride
{
    case SystemValue;
    case UserValue;
}
