# HQ-212 handoff

You are picking up ticket HQ-212 on our fork of the `huey` task queue, checked out at `/app/huey`. In short: when a task fails for the last time it disappears, and on-call needs to see what died and put it back.

The ticket does not spell out the behaviour. It was agreed across team records and with the colleagues who own each area. Use the `workplace` command:

- `workplace search HQ-212`, then `workplace read <ID>` for full records
- `workplace people` to see who owns what
- `workplace ask <person> "<question>"` for decisions that were never written down; ask specific questions, and follow up when someone asks you to
- `workplace inbox` for messages colleagues send you while you work

Records can be drafts or out of date. Rely on approved records and on what the owner of an area tells you.

Implement the change in `/app/huey`. Existing behaviour must keep working for queues that do not use the new feature. A Redis server is installed (`redis-server --daemonize yes --save ''`) so you can exercise the Redis backends.

Finish by writing the delivery notes the team's checklist asks for. The working tree is your submission.
