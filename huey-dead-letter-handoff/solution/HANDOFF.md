# HQ-212 delivery notes

## Shipped

Opt-in dead-letter handling with the public surface in API-9, amended by UPD-1 (poison guard), on the Memory, SQLite, file and Redis backends including the priority and expiring variants.

## Behaviour and sources

- What counts as dead: PRIYA-1 final error or timeout; PRIYA-2 rate limit drops; PRIYA-3 locks excluded; PRIYA-4 cancel and revoke excluded; PRIYA-5 expired retries; PRIYA-6 periodic excluded; PRIYA-7 per-task override, results off, immediate mode.
- Workflows: MARCO-1 recorded before handlers and signal; MARCO-2 pipelines resume at the failed step; MARCO-3 stale error results cleared; MARCO-4 requeued chord members are detached; MARCO-5 handlers stay attached.
- Storage: INES-1 backends; INES-2 separate namespace; INES-3 old queues keep working; INES-4 capacity and ordering; INES-5 one winner under concurrency; INES-6 never lose an entry, never alter outcomes; INES-7 serializer at rest and text-only errors.
- Operator actions: THEO-1 to THEO-7 for identity, retry budget, expiry, revocation, removed tasks, bulk requeue and death counts.

## Verification

`redis-server --daemonize yes --save '' && python -m pytest huey/tests` from a tmpfs copy: 304 passed, 125 skipped (optional dependencies).

## Limitations

PostgresStorage (HQ-240) and the contrib backends (HQ-241) are out of scope, as is any CLI. A process killed between claiming an entry and enqueuing it during requeue would lose that entry; INES-6 covers errors, not hard crashes.
