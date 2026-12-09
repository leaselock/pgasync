# pgasync: run PostgreSQL commands in the background through dblink

[![test](https://github.com/merlinm/pgasync/actions/workflows/test.yml/badge.svg)](https://github.com/merlinm/pgasync/actions/workflows/test.yml)

pgasync places queries on a processing queue for deferred, concurrent
execution. It's useful for pushing work into the background, fanning batch
processing out over many connections, and orchestrating work across several
databases. It's 100% SQL and needs only `dblink`, which ships with PostgreSQL.

A daemon procedure, **the orchestrator** (`CALL async.main()`), runs forever
inside the database. It launches tasks over asynchronous dblink connections,
watches them, and records the results. dblink only needs a socket per running
query, so a single orchestrator can track a large number of concurrent tasks.
The practical limits are the loop that polls `dblink_is_busy()` and the
bookkeeping on the task table.

pgasync borrows ideas from libraries and extensions such as pgmq and
pg_background. Pushing tasks never conflicts with running them: the only lock
is the startup mutex that keeps a single orchestrator running.

[pgflow](https://github.com/merlinm/pgflow) builds DAG-style dependency
processing on top of pgasync, and its web console manages both libraries.

![pgflow console dashboard: orchestrator status, task counters, throughput and busy workers](docs/screenshots/dashboard.png)

## Contents

* [Features](#features)
* [How it works](#how-it-works)
* [Why do this in the database?](#why-do-this-in-the-database)
* [Requirements](#requirements)
* [Installation](#installation)
* [Running the orchestrator](#running-the-orchestrator)
* [Configuration](#configuration)
* [Four ways to run a task](#four-ways-to-run-a-task)
* [Running tasks](#running-tasks)
* [Task lifecycle](#task-lifecycle)
* [Queue mode: tasks without a query](#queue-mode-tasks-without-a-query)
* [Monitoring](#monitoring)
* [Web console](#web-console)
* [Performance](#performance)
* [Current state and open research](#current-state-and-open-research)
* [FAQ](#faq)

## Features

* **Run queries in the background**, on the orchestrator's own database or on
  any database dblink can reach.
* **Throttle work** per target and through named concurrency pools.
* **Prioritize tasks**: lower priority values run first, and negative
  priorities are reserved for the orchestrator.
* **Time out tasks** with a default, per-target or per-task timeout.
* **Finish tasks synchronously or asynchronously.** Synchronous tasks complete
  when their query returns. Asynchronous tasks complete when something calls
  back, for example a Lambda function or an HTTP service.
* **Defer and restart tasks.**
* **Keep history in the queue.** The queue *is* the history log: every task,
  its timing and its error stay queryable with plain SQL until
  `task_keep_duration` expires.
* **Deploy anywhere dblink runs.** There are minimal dependencies, so it works
  on cloud SQL platforms as well as self-managed servers.

## How it works

```
                   orchestration server database
 ┌──────────────────────────────────────────────────────────────────────┐
 │  async.push_tasks() ──► async.task  (READY, partitioned by processed)│
 │                              │                                       │
 │   CALL async.main()  ── loop ┤ run_internal: finish / defer requests │
 │   (one, advisory lock)       │ reap_tasks:   collect finished queries│
 │                              │ run_tasks:    start READY tasks       │
 │                              │ routines:     LOOP hooks (e.g. flow)  │
 └──────────────────────────────┼───────────────────────────────────────┘
                                │ asynchronous dblink, one connection per worker
              ┌─────────────────┼──────────────────┐
              ▼                 ▼                  ▼
        target "SELF"      target "WH"        target "EXT_API"
        (same database)    (another db)       (asynchronous_finish:
                                               completes via callback)
```

* **The server database** holds the configuration and the task table. It can be
  a dedicated database or share an application database.
* **Unfinished tasks live in their own partition** (`async.task_running`), so
  the orchestrator's working set stays small however much history builds up.
* **The orchestrator is a stored procedure** that loops forever. Each cycle it
  processes internal requests, reaps completed queries, starts eligible tasks
  up to the worker and pool limits, and runs any registered `LOOP` routines.
  An advisory lock ensures only one runs at a time.
* **A target** is a database connection string, and each target is also a
  concurrency pool.

## Why do this in the database?

Most orchestrators run their logic in an application language and keep their
state in a database. async turns that around: the scheduler, the queue and
the history are tables and procedures inside PostgreSQL, and the work is SQL
sent to PostgreSQL servers. Some consequences are easy to underestimate:

* **There's nothing else to run.** If you run PostgreSQL, adopting async means
  installing a schema and keeping one procedure running. There is no worker
  fleet, broker or scheduler cluster to deploy, secure and upgrade.
* **The record of intent sits next to the data.** A task pushed from a
  transaction commits or rolls back with the business data that caused it.
  App-driven systems approximate this with outbox tables and reconciliation
  jobs.
* **The state is the log, and both are queryable.** Every task, its timing and
  its error is a row. Monitoring questions are SQL, and new ones need a view,
  not a metrics pipeline.
* **Throttling is first class.** Targets and pools put a hard limit on what
  each server is asked to do at once, which matters when the workers are
  production databases.
* **The database calls the application, not the other way round.** This is a
  still unusual school of development (the author is a committed member), but
  a growing one. The database is close to the business domain, transactional,
  highly standardized, and present in nearly every technical domain, so it's
  a natural place for the control plane. Services are reached from SQL
  (extensions such as `http` and `aws_lambda`, or an
  [asynchronous-finish target](#2-with-routine-asynchronous-finish-target-start-then-wait-for-a-callback)
  that calls back), and async records what was asked for and what came of
  it. Side effects outside the database aren't covered by its transactions,
  so those calls still need to be idempotent and safe to retry; the task row
  is the durable record to retry from.

**Who it's for.** Work that is mostly SQL, spread over a fleet of PostgreSQL
databases: data warehouses on PostgreSQL, sharded or multi-tenant layouts, ETL
between databases, KPI and reporting batches. In practice such fleets number
in the dozens or hundreds of databases. Past that, or for work that is mostly
application code, a purpose-built distributed system is the better fit.

**Synchronous or asynchronous finish: guarantees against scale.** The two
target styles trade differently, and the choice is made per target:

* **Synchronous:** the connection *is* the task. While the connection is
  busy, the work is running; when the query returns, the work is done and the
  result is in hand; when the connection dies, the work is gone. The
  orchestrator's view matches reality one to one, so failures are simple and
  deterministic. This is a strength of orchestrating only database targets,
  and the reason synchronous is the default. The cost is scale: every running
  task holds a worker connection, so concurrency is bounded by `workers`, with
  a practical limit in the hundreds. (A backend notices that its client went
  away only when it next uses the socket; on targets,
  `client_connection_check_interval`, PostgreSQL 14+, closes most of that
  gap.)
* **Asynchronous finish:** the query starts the work and returns, and the task
  completes when something calls back. No connection is held while the work
  runs, so the limit becomes how many tasks the orchestrator can start and
  finish: [1,000 to 10,000+ per second](#performance) on modest hardware.
  Database tasks typically take seconds to minutes, so that is tens of
  thousands of tasks in flight at once, a tremendous amount of work. The cost
  is that the orchestrator holds a belief rather than an observation: work
  can finish without reporting, report late, or outlive a cancel, and
  timeouts and callbacks reconcile the difference.

## Requirements

* **PostgreSQL 16 or later.** The scripts use its syntax (subqueries in
  `FROM` without an alias), and the server script refuses older servers.
  Tested on PostgreSQL 16, 17, 18 and 19 (in CI, on every push).
* **`dblink`**. `async.sql` runs `CREATE EXTENSION IF NOT EXISTS dblink`
  itself, and the extension packaging requires it.
* **Connection strings that can reach each target** from the server, and that
  let the server reach itself (see
  [How the server reaches itself](#how-the-server-reaches-itself)).
  Non-superuser dblink connections must authenticate with a password.
* **Optional: `pg_cron`**, to keep the orchestrator running.

## Installation

The library comes in two parts:

| File | Install on | Purpose |
|---|---|---|
| `async_upgrade.sql` | wherever `async.sql` goes, just before it | schema changes for existing installs ([Upgrading](#upgrading)); does nothing on a fresh install |
| `async.sql` | every database that uses async (server and clients) | types, client API (`push_tasks`, `finish`, `defer`, …) |
| `async_server.sql` | the orchestration server only | tables, orchestrator, maintenance |
| `async_ui.sql` | the orchestration server (optional) | monitoring views and helpers (`v_server_info`, `tail`, …) |

The scripts are idempotent: tables are created once, and functions and views are
replaced on every run. Install the files in this order, as the role that will
own the `async` schema and run the orchestrator.

### Where to install it

The orchestration server (the database with `async_server.sql`) can live in
three places. The choice is about isolation versus simplicity; the scripts are
the same in every case.

| | 1. In an existing application database | 2. Standalone database on an existing server | 3. Fully standalone server |
|---|---|---|---|
| **What** | `async_server.sql` in the database your application uses | a new database (e.g. `orchestrator`) on a server that already hosts your databases | a dedicated PostgreSQL server that only runs the orchestrator |
| **Install mode** | [2](#2-into-an-existing-database-scripts) | [3](#3-dedicated-orchestration-server-with-client-and-target-databases) | [3](#3-dedicated-orchestration-server-with-client-and-target-databases) |
| **Pushing tasks from the application** | in the application's own transaction: `push_tasks` commits or rolls back with it | through dblink (client mode): commits on its own, immediately, whatever the caller does | through dblink, as in 2, plus a network hop |
| **Resources** | shares everything with the application | separate database, but shares the server's CPU, memory, I/O, WAL, connections and autovacuum workers | its own |
| **Effort** | least: one database, no client setup | low: one more database, `async.sql` and `async.server()` in each client database | most: another server to run, back up, monitor and secure |

**1. In an existing application database**

* **Pros:** the simplest setup. Tasks are pushed atomically with the data
  they act on, so a task can't exist for a change that rolled back, nor a
  change be committed without its task. The `SELF` target reaches the
  application's tables directly. There is one database to back up, and no
  cross-database credentials beyond the orchestrator's own connection string.
* **Cons:** the orchestrator's write load (the task table, worker and pool
  tracking, the server log, their vacuuming) competes with the application.
  Task history lands in the application's backups and dumps. Each worker slot
  is a connection counting against the application server's
  `max_connections`. Maintenance and restarts of the two are tied together.
* **Good for:** a single application, moderate task volumes, and work that
  must be transactional with application data.

**2. Standalone database on an existing server**

* **Pros:** the task tables, history and configuration are kept out of the
  application databases: separate backups, and the orchestrator database can
  be dropped, restored or rebuilt on its own. One orchestrator can serve
  every database on the server (and beyond). dblink connections stay local,
  so round trips are cheap. Application databases only need the small client
  library (`async.sql`).
* **Cons:** CPU, memory, I/O, WAL, connections and autovacuum workers are
  still shared with the server's other databases, so a heavy task load is
  felt by them. Pushes from application databases go through dblink: they
  commit independently of the caller's transaction (a task can survive its
  caller's rollback, and a push fails if the orchestrator database is
  unreachable).
* **Good for:** orchestrating several databases on one server, keeping task
  history out of application backups, without new infrastructure.

**3. Fully standalone server**

* **Pros:** full isolation: the orchestrator can't starve applications and
  vice versa. The server can be tuned for the orchestrator's churn (aggressive
  autovacuum on the task tables, a short `light_maintenance_sleep`, enough
  `max_connections` and `/dev/shm` for many workers) without affecting
  anything else, and scaled, upgraded and made highly available on its own
  schedule. It can orchestrate work across many servers, and it is a separate
  security boundary.
* **Cons:** another server to run, back up, monitor and secure. Every task is
  a network round trip to its target, which lowers per-task throughput
  compared with local dblink (the figures in [Performance](#performance) are
  for the local case). Pushes go through dblink as in 2, and network problems
  between the servers show up as failed pushes, unreachable targets and
  timed-out tasks. Connection strings need passwords (or certificates).
* **Good for:** high task volumes, work spread over many servers, or
  environments where isolation and independent operation matter more than
  simplicity.

Whichever you choose, the databases tasks *run in* (targets) need nothing
installed unless the tasks call back into async (asynchronous finish, defer,
pushing more tasks), in which case they need `async.sql` in client mode.

Pick the installation mode that fits your environment.

### 1. Docker: self-contained, with the web console

The quickest way to try pgasync and pgflow together. The pgflow repository's
console (`ui/deploy`) starts PostgreSQL with both libraries installed, an
orchestrator, PostgREST and the web UI:

```sh
# async and flow checked out side by side, e.g. lib/async and lib/flow
cd lib/flow/ui/deploy
docker compose up -d
open http://localhost:8080          # psql: psql -h localhost -p 5433 -U postgres flowdb
```

See the [console README](https://github.com/merlinm/pgflow/tree/master/ui) for
details.

### 2. Into an existing database (scripts)

Server and targets live in the same database. This is the simplest
production setup.

```sh
psql -d mydb -v ON_ERROR_STOP=1 -f async_upgrade.sql -f async.sql -f async_server.sql -f async_ui.sql
```

```sql
-- tell async how to reach itself, and define targets
SELECT async.configure('{
  "control": {"self_connection_string": "host=localhost dbname=mydb user=async_owner password=..."},
  "targets": [
    {"target": "SELF", "connection_string": "host=localhost dbname=mydb user=async_owner password=...",
     "max_concurrency": 8}
  ]
}');
```

Then [start the orchestrator](#running-the-orchestrator).

### 3. Dedicated orchestration server, with client and target databases

Use this when the orchestrator should be isolated from application databases,
or when work spans several databases.

```sh
# orchestration server
psql -d orchestrator -f async_upgrade.sql -f async.sql -f async_server.sql -f async_ui.sql

# each database that pushes or finishes tasks (client)
psql -d appdb -f async_upgrade.sql -f async.sql
psql -d appdb -c "SELECT async.server('host=orch.internal dbname=orchestrator user=... password=...')"
```

* **Clients:** in a client database, `async.push_tasks()`, `async.finish()`,
  `async.defer()`, `async.get_tasks()` and `async.get_tasks_wait()` forward
  to the server over dblink.
* **Targets:** databases that only *run* tasks need nothing installed, unless
  the tasks themselves call back into async (for example asynchronous finish
  or defer).

### 4. Bundled scripts

`dist/build.sh` concatenates the sources into single files:

```sh
cd dist && ./build.sh
psql -d mydb -f scripts/async_server_full.sql    # async + async_server + async_ui
psql -d clientdb -f scripts/async_client_full.sql
```

### 5. As an extension (self-managed servers)

`dist/extension` contains PGXS packaging, also published on
[PGXN](https://pgxn.org/dist/async/) as `async`. It needs filesystem access
to the server, so it isn't an option on most managed cloud platforms.

```sh
pgxn install async            # from PGXN, or from a checkout:
make install                  # both extensions; PG_CONFIG=... if needed
```

```sql
CREATE EXTENSION async CASCADE;          -- server database (creates dblink too)
CREATE EXTENSION async_client CASCADE;   -- client databases
```

To give the server its own connection string, `SET
async.self_connection_string` first (see
[How the server reaches itself](#how-the-server-reaches-itself)).

Things to know about the extension packaging:

* **`CREATE EXTENSION` needs a superuser** (dblink's does too), and the
  objects live in the `async` schema, which can't be moved.
* **Backups miss extension table data.** `pg_dump` doesn't dump the data of
  tables created by an extension unless they're registered with
  `pg_extension_config_dump()`, so the configuration and task history would be
  missing from logical backups.
* **Upgrades use `ALTER EXTENSION async UPDATE`.** See
  [Upgrading](#upgrading).

#### How the server reaches itself

The orchestrator connects to its own database over dblink (deferral, request
latches, logging, the `SELF` target), and won't start if it can't. Unless
told otherwise it uses the server's socket directory and port, as the
orchestrator's user, to the current database
(`async.default_self_connection_string()`); roles that can't read the socket
directory get `localhost` instead. That works for a superuser where local
connections are trusted or use peer authentication. Anyone else, and any
server where it doesn't work, gives a connection string at install time:

```sql
SET async.self_connection_string = 'host=localhost port=5432 dbname=mydb user=async_owner password=...';
CREATE EXTENSION async CASCADE;   -- or load the scripts in this session
```

When the setting is present while the scripts load (`CREATE EXTENSION`,
`ALTER EXTENSION ... UPDATE`, or a plain script load), it replaces the
configured `self_connection_string`, for the self targets too. Every load
then checks the connection and, if it fails, warns that the orchestrator
won't start until it can. Set it with `SET` in the installing session rather
than `ALTER DATABASE ... SET`, which would keep the password in the catalog.
Later, `async.configure()` changes it like any other setting.

### 6. Managed cloud (RDS, Cloud SQL, Azure, …)

Use mode 2 or 3 with the plain scripts:

* **dblink** is available on the major platforms; enable it with
  `CREATE EXTENSION dblink`, or let `async.sql` do it.
* **Passwords:** the orchestrator is usually not a superuser there, so every
  connection string, including `self_connection_string`, needs a password.
* **pg_cron**, where offered, is the easiest way to keep the orchestrator
  running.

### Upgrading

Versions are numbered `major.minor`, and the client and server parts share one
number. The installed version is in `async.client_control.version` (client
part) and `async.control.version` (server part).

* **Minor version:** functions and views changed, nothing else. Re-running the
  scripts in the same order upgrades the install, because every function and
  view is `CREATE OR REPLACE`.
* **Major version:** the schema changed. A table or a composite type gained,
  lost or changed a column; a function was dropped, or changed its arguments
  or return type; a view lost or changed a column. These changes go in an
  upgrade file.

| Version | Changes |
|---|---|
| 5.2 | the orchestrator no longer starts a task in the same cycle that pushed it, before the push is committed: a task that called back at once couldn't see its own row. A flow node pushing its steps as soon as it started (`flow.push_steps`) could have them refused as if the node weren't running, so the node finished with no steps; before pgflow's refusal check, the node finished without waiting for them. Tasks pushed by a finish now start one cycle later |
| 5.1 | fixes an orchestrator deadlock with tasks that push tasks: `async.push_tasks()` waited on the pool counts the orchestrator was updating, while the orchestrator waited on the task's own row; the orchestrator exited, and its restart cancelled open flows (seen with flow nodes pushing their steps as soon as they start) |
| 5.0 | [finish messages](#finish-messages-async-50): `async.finish()` called from outside the orchestrator records its request in `async.finish_message_0` / `_1`, append-only tables rotated hourly, instead of pushing an internal `async.finish` task; every asynchronous finish used to cost a second task in `task_running` and `task_complete`. Requests still queued as tasks are converted by the upgrade. `async.v_run_internal` is dropped. Maintenance is split into `heavy_maintenance()`, `light_maintenance()` and `finish_message_maintenance()`. Needs pgflow 3.1 or later |
| 4.0 | `vacuum_truncate` off on `task_running`, `worker` and `concurrency_pool_tracker` (vacuum's truncation of these hot tables took exclusive locks that stalled processing for seconds); `light_maintenance_sleep` defaults to 2 seconds (existing installs keep their configured value); `v_server_info` reports the oldest snapshot in the database (`oldest_snapshot_*`), and counts pending tasks from an index, up to 100,001, instead of reading all of `task_running` |
| 3.2 | the orchestrator's hottest path: `run_tasks()` and `finish_internal()` collect each cycle's tasks in a `jsonb[]` instead of appending to a jsonb array, which copied everything appended so far on every append (quadratic in the tasks per cycle); measured at 100 workers, about 30% more plain tasks per second.  `finish_internal()` updates each task and manages the pool count in one statement instead of two: a task that releases its slot without finishing (yielding untracked, deferred, paused) is written once, not twice |
| 3.1 | `async.set_pool_limit()` ([changing a pool's limit while the orchestrator runs](#changing-a-pools-limit-while-the-orchestrator-runs)); paused tasks (`async.finish(…, 'PAUSED')`) release their pool slot, as deferred ones do, instead of keeping it, which could leave a pool's count high, or negative after a restart; light maintenance logs a negative pool count as a `WARNING` before resetting it |
| 3.0 | [task counts](#task-counts) per minute: `async.task_minute`, `async.task_count_state`, `async.count_tasks()`, `async.minute_counts()`, `async.first_task_since()`; the client part has no changes but moves to 3.0 with the server |
| 2.0 | `get_tasks()` no longer waits inside the call; the old `get_tasks(TEXT, INT, INTERVAL)` and `get_tasks_internal(TEXT, INT, INTERVAL)` are dropped ([queue mode](#queue-mode-tasks-without-a-query)); `async.control.synchronous_commit` (NULL on upgraded installs, `off` on new ones); `light_maintenance_sleep` defaults to 5 seconds; version stamps and checks |
| 1.0 | first release |

**How major upgrades are applied.** Upgrade code doesn't go in the main
scripts. Each major version has its own upgrade file, `upgrade/<major>.0.sql`,
and `dist/build.sh` joins them into `async_upgrade.sql`, which is committed.
That file is loaded before the main scripts:

```sh
psql -d mydb -v ON_ERROR_STOP=1 \
  -f async_upgrade.sql -f async.sql -f async_server.sql -f async_ui.sql
```

An install is still a list of SQL files loaded in order, with no other tooling,
so deploy systems that load scripts in a fixed order keep working; add
`async_upgrade.sql` ahead of `async.sql` on servers and clients. The order does
the rest:

* **Fresh install:** the async tables don't exist yet, so every upgrade file
  skips itself. The main scripts then create the latest schema directly; the
  table definitions in `async.sql` and `async_server.sql` always show the
  current shape.
* **Existing install:** each upgrade file checks the major version recorded
  in `async.client_control` (client part) and `async.control` (server part),
  and applies only where the install is older. Upgrade files run before the
  main scripts, so columns exist and old function signatures are gone before
  functions and views are replaced.
* **Re-running is safe.** Upgrade files that already applied skip themselves,
  so `async_upgrade.sql` can be loaded on every deploy.
* **The main scripts record the version.** The last statement of `async.sql`
  and of `async_server.sql` writes the full `major.minor`. These are the only
  writes the scripts make to `async.control`; everything else there is local
  configuration.
* **Server parts skip on client installs**, which have no `async.control`.
* **Skipping the upgrade file is caught.** Each main script starts by checking
  the recorded version. If an existing install is older than the script's
  major version, it stops with an error such as `async 1.0 is installed: load
  async_upgrade.sql before async.sql to upgrade it to 2.x`, before replacing
  anything. Load the scripts with `ON_ERROR_STOP`, so the error ends the
  load.

**Before a major upgrade.** An upgrade may lock `async.task` while it runs.
Pausing the orchestrator first is recommended; when to do it is up to you. A
running `CALL async.main()` also keeps the old body of `main()` until it's
restarted, so restart the orchestrator after any upgrade that changes it.

**Version checks.** `async.main()` compares the client and server versions
recorded in the database when it starts. It refuses to start when the majors
differ (the scripts were only partly applied) and logs a warning when only the
minor differs. Client databases check the server too: the first call in a
session that forwards to the server (through `async.server()`) compares
versions over dblink, raises an error if the majors differ and warns if only
the minor does. If the server can't be asked, the client warns and carries
on. Products built on pgasync can check its version too; pgflow refuses to
start on a pgasync major it doesn't support.

**Upgrade the server first.** A client on a newer major than its server is
refused, so in a setup with client databases, deploy the major upgrade to
the orchestration server before its clients. Between the two deploys,
clients still on the old version keep working, since the old version has no
client check.

**Rules for writing upgrade files:**

* **Plain DDL and DML only.** Upgrade files run before the main scripts, so on
  an existing install any library function they called would still be the old
  version.
* **Keep the main scripts and the upgrade files in step.** A fresh install and
  an upgraded one must end up with the same schema. Before releasing a major
  version, build one database fresh and one by upgrading from the previous
  release, and compare `pg_dump --schema-only` of the two.
* **A released upgrade file doesn't change.** Until its version is tagged, it
  can be edited (two schema changes in one cycle go in the same file). After
  that, fixes go in the next version's file.
* **No `/*` inside comments.** PostgreSQL nests block comments, so
  `upgrade/*.sql` in a comment opens a second one.
* **Avoid rewriting large tables.** `ADD COLUMN` with a constant default is
  cheap; a volatile default or a type change rewrites `async.task`.
* **Downgrades aren't supported.** Restore from a backup instead.

**Extensions.** `dist/build.sh` writes the install script for the current
version and an update script from each version listed in its `RELEASED`
variable, so `ALTER EXTENSION async UPDATE` handles minor and major upgrades
alike. Each update script is the full script, `async_upgrade.sql` first,
because loading it again is always safe. Extension scripts silence notices, so
the "upgrading" notices only show for plain script loads.

## Running the orchestrator

`CALL async.main()` starts the orchestrator and never returns. It
returns immediately if another orchestrator already holds the lock, so
starting it repeatedly is safe. That makes a periodic "keep it running" job
the normal way to operate it.

| How | When | Command |
|---|---|---|
| **pg_cron watchdog** | recommended where pg_cron exists | `SELECT cron.schedule('async-orchestrator', '* * * * *', 'CALL async.main()');` |
| **External loop** | no pg_cron; systemd, a container, a supervisor | `while true; do PGOPTIONS='-c client_min_messages=warning' psql -X -q -c 'CALL async.main()'; sleep 5; done` |
| **Docker stack** | console quick start | the `orchestrator` service does the loop above |
| **Web console** | ad hoc | **Start** on the dashboard (launches `async.main()` in a detached dblink session) |
| **Manual mode** | debugging | `CALL async.main(_manual_mode := true);` then `CALL async.cycle();` per iteration |

The orchestrator logs with `RAISE NOTICE` as well as to `async.server_log`.
When running it from a client, set `client_min_messages` to `warning`.

Controlling a running orchestrator:

```sql
UPDATE async.control SET paused = true;   -- stop starting new tasks
UPDATE async.control SET paused = false;  -- resume
UPDATE async.control SET enabled = false; -- ask it to exit after the current cycle
CALL async.main(true);                    -- force: terminate the running one and take over
```

## Configuration

Async is configured with JSON via `async.configure()`:

```json
{
  "control": { ... },
  "targets": [ { ... }, ... ],
  "concurrency_pools": [ { ... }, ... ]
}
```

> **`async.configure()` replaces the whole configuration.** Any target or pool
> not in the document is deleted, and deleting a target **also deletes its task
> history** (`ON DELETE CASCADE`). Always send the complete configuration. The
> web console does this for you and refuses to drop targets that flow nodes use.

### control (optional; every field optional)

| Field | Default | Meaning |
|---|---|---|
| `workers` | 100 | max concurrent dblink connections across all targets (yielded asynchronous tasks don't count while waiting) |
| `idle_sleep` | 0.1 | seconds to sleep when there's nothing to do |
| `default_timeout` | 1 hour | tasks running longer are cancelled and fail (`TIMED_OUT`) |
| `task_keep_duration` | 30 days | how long finished tasks are kept |
| `light_maintenance_sleep` | 2 seconds | interval for light maintenance (`VACUUM ANALYZE` of `task_running`, worker and pool tables, while there is work). Short enough to replan soon after a burst of new tasks, and to keep the busy tables small; see [Query plans after a burst](#query-plans-after-a-burst) and [A million tasks](#a-million-tasks-async-32). (The default was 1 minute before 2.0 and 5 seconds before 4.0; existing installs keep their configured value: `UPDATE async.control SET light_maintenance_sleep = '2 seconds'` to change it.) |
| `synchronous_commit` | `off` | `synchronous_commit` for the orchestrator's own transactions, set by `async.main()` when it starts (restart the orchestrator after changing it): `on`, `off`, `local`, `remote_write`, `remote_apply`, or NULL to inherit the server, database or role setting. Every orchestrator cycle that changes anything commits, and waiting for the WAL flush on each one limits the cycle rate. With `off`, a crash can lose the last fraction of a second of orchestrator bookkeeping; the crash also drops every worker connection, and startup cleanup (`async.main()`, and `flow.async_startup()` for pgflow) reconciles running tasks either way. Work on targets and client calls such as `push_tasks()` and `finish()` keep their own setting. With synchronous replicas, `local` skips the replica wait but still flushes locally. Installs upgraded from 1.0 get NULL, so they keep the setting they had. |
| `heavy_maintenance_sleep` | 24 hours | interval for heavy maintenance (purging old tasks, …) |
| `self_target` | `async.self` | name of the internal target the orchestrator uses for its own work |
| `self_connection_string` | the server's socket and port, as the orchestrator's user, to its database | how the orchestrator connects to its own database ([more](#how-the-server-reaches-itself)) |
| `self_concurrency` | 4 | workers reserved for internal tasks |
| `default_concurrency_pool_workers` | 4 | max workers of a pool that's only named by a task |
| `advisory_mutex_id` | 0 | advisory lock id for the single-orchestrator mutex |

`async.control` also holds runtime state, such as `enabled`, `paused`, `pid`,
`running_since`, `debug_log`, and `startup_routines` / `loop_routines` (hooks
registered with `async.push_routine()`; pgflow uses them).

### targets

| Field | Default | Meaning |
|---|---|---|
| `target` | required | name |
| `connection_string` | required for tasks with a query | libpq connection string used by dblink; not needed for a target used only for no-routine tasks |
| `max_concurrency` | 8 | the target's own concurrency pool size |
| `asynchronous_finish` | false | a task isn't complete when its query returns (or when it is fetched); something must call `async.finish()`. See [Four ways to run a task](#four-ways-to-run-a-task) |
| `default_timeout` | none | overrides the control default for this target |
| `concurrency_track_yielded` | false | whether yielded (waiting) tasks keep holding a pool slot |

Newer versions of `async.main()` create a `SELF` target, pointing at the
orchestrator's own database, if it doesn't exist.

### concurrency_pools

Every target is already a pool of the same name. Define extra pools to throttle
groups of tasks across targets:

| Field | Meaning |
|---|---|
| `concurrency_pool` | name |
| `max_workers` | max concurrently running tasks in the pool |

Example:

```sql
SELECT async.configure('{
  "control": {"workers": 100, "default_timeout": "2 hours"},
  "targets": [
    {"target": "SELF", "connection_string": "host=localhost dbname=mydb user=app password=...", "max_concurrency": 8},
    {"target": "WH",   "connection_string": "host=wh.internal dbname=warehouse user=etl password=...", "max_concurrency": 16},
    {"target": "LAMBDA", "connection_string": "host=localhost dbname=mydb user=app password=...", "asynchronous_finish": true, "max_concurrency": 100}
  ],
  "concurrency_pools": [{"concurrency_pool": "reports", "max_workers": 2}]
}');
```

#### Changing a pool's limit while the orchestrator runs

The orchestrator reads each pool's limit when the pool is first used and keeps
it until it restarts, so a changed configuration doesn't reach a running
orchestrator by itself. `async.set_pool_limit(pool, max_workers)` changes the
limit in force now, until the orchestrator restarts: to give a pool more room
for a while, hold one back, or test. It returns the limit in force.

```sql
SELECT async.set_pool_limit('LAMBDA', 200);   -- now, until restart
SELECT async.set_pool_limit('LAMBDA', NULL);  -- back to the configured limit
```

* **NULL goes back to the configured limit**, which is also how to apply a
  changed configuration without a restart.
* **Lowering a limit doesn't stop running tasks.** New ones start once the
  pool is below it.
* **The limit is kept while the pool is idle.** Idle pools that aren't
  targets are normally dropped and recreated at the configured limit; one
  with a limit set this way is kept.
* **The pgflow console** shows the limit in force on Targets & pools, marks
  one that differs from the configuration, and lets operators set it.

A pool's worker count never goes below zero unless slots were released that
were never taken, a bug in task tracking. Light maintenance logs a `WARNING`
in `async.server_log` with the count and the tasks actually running in the
pool (at most every 10 minutes per pool), and resets the pool once no task
uses it.

## Four ways to run a task

Two independent choices decide how a task runs:

* **With or without a routine.** A task with a query (a "routine", usually
  `CALL some_procedure(...)`) is executed by the orchestrator on the target
  through dblink. A task with a NULL query is never executed by async: an
  external consumer fetches it with `async.get_tasks()`.
* **Normal or asynchronous-finish target.** On a normal target a task is done
  when its query returns (or when it is fetched). On a target with
  `asynchronous_finish = true` it waits, YIELDED, until something calls
  `async.finish()` (or `flow.finish()`), or until it times out.

|  | Normal target | Asynchronous-finish target |
|---|---|---|
| **With routine** | **1. Run.** async runs the query; done when it returns | **2. Start, then wait for a callback.** async runs the query to start the work; done when a callback reports back |
| **No routine** | **3. Queue, fetch and forget.** a consumer fetches it; done at fetch | **4. Queue, fetch and acknowledge.** a consumer fetches it, then reports back |

### 1. With routine, normal target: "run"

The orchestrator sends the query to a worker connection on the target and
reaps it when it returns. It is the default and by far the most common style;
every flow node and step on a normal target runs this way.

* **Done when:** the query returns: FINISHED, or FAILED with the error.
* **Pool slot:** held while the query runs.
* **Timeout:** the query is cancelled and the task finishes as TIMED_OUT.
* **Throughput:** about 9,000–10,000 trivial tasks/s steady on a laptop
  (see [Performance](#performance)).
* **Use it for:** work that is SQL in a database async can reach and finishes
  within the query: ETL steps, refreshing materialized views, partition
  maintenance, batch updates, calling procedures in other databases, running
  many of them concurrently under pool limits.
* **Example:** `async.task('CALL refresh_reports()', 'WH')`

### 2. With routine, asynchronous-finish target: "start, then wait for a callback"

The query runs as in style 1, but its job is to start work that continues
elsewhere (a Lambda function, an HTTP call, a batch system, a child flow).
When it returns, the task becomes YIELDED and waits for the external system
to call `async.finish(task_ids, 'FINISHED' | 'FAILED', message)`. The task id
is available to the query as `##flow.TASK_ID##`, so it can be handed to the
external system.

* **Done when:** the callback arrives, or the task times out (TIMED_OUT).
* **Pool slot:** released when the task yields, unless the target sets
  `concurrency_track_yielded` (or the task `track_yielded`), so a few worker
  connections can keep many long external jobs in flight.
* **Use it for:** long or external work you don't want holding a database
  connection: serverless functions, external APIs and webhooks, jobs on other
  systems, and in flow, nodes that spawn child flows (`steps_to_flow`). The
  demo `demo.stress_async_callbacks` runs this way.
* **Variants:** push with `_run_type := 'EXECUTE_NOASYNC'` to run a task on
  an asynchronous-finish target as style 1, completing when its query returns.
* **Example:** `async.task('CALL invoke_lambda(''resize'', ##flow.TASK_ID##)', 'LAMBDA')`

### 3. No routine, normal target: "queue, fetch and forget"

Nothing is executed. The orchestrator moves the task to RUNNING within the
target's pool limit, and a consumer claims it with `async.get_tasks()` or
`CALL async.get_tasks_wait()`; claiming marks it finished.

* **Done when:** fetched. There is no acknowledgement and no failure state.
* **Delivery:** at most once. If the consumer dies after fetching, the task
  is gone.
* **Pool slot:** released on the orchestrator's next cycle after the fetch.
* **Throughput:** 4,300–7,100 tasks/s steady with 4 consumers (100,000
  tasks), paced by the orchestrator.
* **Use it for:** best-effort signals where a lost message is acceptable or
  is corrected later: notifications, cache invalidation, "something changed"
  events for an external process.
* **Watch out:** nothing is acknowledged, so there is no failure record for
  work a consumer couldn't do.

### 4. No routine, asynchronous-finish target: "queue, fetch and acknowledge"

Like style 3, but fetching marks the task YIELDED, and the consumer reports
the outcome with `async.finish()`.

* **Done when:** the consumer calls `async.finish(ids, 'FINISHED')` or
  `async.finish(ids, 'FAILED', reason)`. A task fetched but not finished, or
  never fetched, finishes as TIMED_OUT when its timeout passes, and can be
  re-queued with `async.restart_task()`. async does not redeliver on its own.
* **Pool slot:** held from dispatch until finished or timed out, so
  `max_concurrency` limits how many tasks are in flight with consumers.
* **Throughput:** 8,000–8,300 tasks/s steady with 4 consumers claiming and
  acknowledging 500 at a time (100,000 tasks).
* **Use it for:** work done by processes outside PostgreSQL (application
  workers, GPU jobs, email or file processing) where you need to know whether
  each task succeeded, keep a failure record, and time out stuck work. This is
  the closest to pgmq.

### Choosing

1. **Can the work be done by SQL in a database async can reach?** Use a
   routine (styles 1 and 2): async runs it, records the outcome and enforces
   timeouts, at the highest throughput.
   * Does it finish when the query returns? **Style 1.**
   * Does the query only start work that finishes elsewhere, later? **Style 2.**
2. **Is the work done by a program that pulls work from a queue?** Use no
   routine (styles 3 and 4).
   * Do you need to know it succeeded, retry failures, or time out stuck
     work? **Style 4.**
   * Is losing a task when a consumer crashes acceptable? **Style 3.**

The same target setting (`asynchronous_finish`) decides between 1 and 2, and
between 3 and 4; a target can serve both routine and no-routine tasks.

## Running tasks

```sql
async.push_tasks(
  _tasks async.task_push_t[],
  _run_type async.task_run_type_t DEFAULT 'EXECUTE',
  _source TEXT DEFAULT NULL) RETURNS SETOF BIGINT        -- the new task ids
```

`async.task_push_t` describes one task:

| Field | Meaning |
|---|---|
| `query` | the SQL to run; NULL for a task an external consumer fetches with `async.get_tasks()` (see [Four ways to run a task](#four-ways-to-run-a-task)) |
| `target` | where to run it (required) |
| `task_data` | JSON carried with the task (opaque to async) |
| `priority` | default 0; lower runs first; negative values are reserved for the orchestrator |
| `concurrency_pool` | throttle through this pool instead of the target's |
| `manual_timeout` | per-task timeout |
| `track_yielded` | whether the task keeps its pool slot while yielded |

`async.task()` builds one with defaults:

```sql
async.task(_query TEXT, target TEXT, task_data JSONB DEFAULT NULL, priority INT DEFAULT 0,
           concurrency_pool TEXT DEFAULT NULL, manual_timeout INTERVAL DEFAULT NULL,
           track_yielded BOOL DEFAULT NULL) RETURNS async.task_push_t
```

`_run_type`:

| Run type | Meaning |
|---|---|
| `EXECUTE` | run normally |
| `EXECUTE_NOASYNC` | run, ignoring the target's `asynchronous_finish` flag |
| `EMPTY` | don't run; record it as finished (success) |
| `DOA` | don't run; record it as failed ("dead on arrival") |

`_source` is free text recording who pushed the task.

Examples:

```sql
-- one task against the same database
SELECT async.push_tasks(array[async.task('SELECT 0', 'SELF')]);

-- 1000 tasks
SELECT async.push_tasks(array_agg(async.task('SELECT pg_sleep(0.1)', 'SELF')))
FROM generate_series(1, 1000);

-- throttled through a named pool, with a timeout
SELECT async.push_tasks(array[
  async.task('CALL refresh_reports()', 'WH', concurrency_pool := 'reports',
             priority := 0, manual_timeout := '10 minutes')]);
```

### Finishing, cancelling, deferring

| Function | Purpose |
|---|---|
| `async.finish(task_ids BIGINT[], status async.finish_status_t, error_message TEXT [, duration INTERVAL])` | complete tasks, e.g. a callback for asynchronous-finish targets (`FINISHED` / `FAILED`) |
| `async.cancel(task_ids BIGINT[], error_message TEXT DEFAULT 'manual cancel')` | cancel tasks, interrupting running queries where possible |
| `async.defer(task_ids BIGINT[], duration INTERVAL)` | release tasks and re-run them after `duration` (polling / "sensor" patterns) |
| `async.restart_task(task_id BIGINT)` | put a finished task back on the queue |
| `async.get_tasks(target, limit)` | for tasks with no query: claim up to `limit` of them for an external consumer, without waiting. On asynchronous-finish targets the consumer must then `finish` them; see [Queue mode](#queue-mode-tasks-without-a-query) |
| `CALL async.get_tasks_wait(target, limit, timeout, tasks)` | the same, waiting up to `timeout` for work and committing between attempts; returns a JSONB array |

All of these also work from a client database (they forward to the server).

## Task lifecycle

```
READY ──► RUNNING ──► FINISHED   (finish_status FINISHED / FAILED / TIMED_OUT / CANCELED / DOA)
                 └──► YIELDED ──► FINISHED   (asynchronous finish: waiting for async.finish())

RUNNING means "query running" for tasks with a routine, and "available to
async.get_tasks()" for tasks without one; see Four ways to run a task.
      ◄── DEFERRED (eligible again after the deferral interval)
```

`async.task_execution_state(task)` returns `READY`, `RUNNING`, `YIELDED` or
`FINISHED`; `finish_status` records how a finished task ended.

## Queue mode: tasks without a query

This section covers styles 3 and 4 of [Four ways to run a task](#four-ways-to-run-a-task) in detail.

A task pushed with a NULL query is never sent through dblink. The
orchestrator still schedules it, but the work is done by external consumers
that claim it with `FOR UPDATE SKIP LOCKED`. This is the pgmq-style use of
async: the queue, priorities, concurrency limits, timeouts and history are
async's, the processing is yours.

| Call | Does |
|---|---|
| `async.get_tasks(target, limit)` | claims up to `limit` available tasks and returns them (`task_id`, `priority`, `times_up`, `task_data`), or nothing. Never waits |
| `CALL async.get_tasks_wait(target, limit, timeout, tasks)` | claims, retrying every 0.1 s until it gets tasks or `timeout` (default 30 s) passes. Returns them in `tasks`, a JSONB array, or NULL. Commits after every attempt, like `async.tail()`, so it must be a top-level `CALL` (or called from a procedure or `DO` block that is), not inside an explicit transaction block |

Neither waits inside a statement on purpose: a statement that sleeps keeps
its snapshot, and a consumer holding a snapshot keeps vacuum from cleaning the
task, worker and pool tracker tables the orchestrator rewrites every cycle,
slowing every orchestrator cycle. If you write your own waiting loop around
`get_tasks()`, commit before you sleep.

```sql
-- producer
SELECT async.push_tasks(array_agg(async.task(NULL, 'MYQUEUE', jsonb_build_object('order_id', id))))
FROM new_orders;

-- consumer loop (asynchronous-finish target): claim, work, acknowledge
DO $$
DECLARE
  _tasks JSONB;
  _ids BIGINT[];
BEGIN
  LOOP
    _tasks := NULL;
    CALL async.get_tasks_wait('MYQUEUE', 100, '30 seconds', _tasks);
    CONTINUE WHEN _tasks IS NULL;

    -- ... do the work for each element of _tasks ...

    _ids := ARRAY(SELECT (t->>'task_id')::BIGINT FROM jsonb_array_elements(_tasks) t);
    PERFORM async.finish(_ids, 'FINISHED', NULL);   -- or 'FAILED', 'reason'
    COMMIT;
  END LOOP;
END $$;
```

The target needs no connection string.

### How it behaves

Measured on PostgreSQL 19 (2026-11-30):

* **Push → READY → RUNNING → claimed.** The orchestrator moves READY tasks
  to RUNNING within a cycle (2–4 ms when idle), taking a slot in the target's
  concurrency pool and setting `times_up` (the target's `default_timeout`, else
  the control default). Only RUNNING tasks can be claimed, in `priority`,
  `entered` order.
* **Consumers see at most `max_concurrency` tasks.** This is how async
  enforces pool limits. With 3,000 tasks pushed to a 2,000 slot target, 2,000
  were claimable and 1,000 stayed READY until claims freed slots. Unlike pgmq,
  the backlog beyond the pool size is not visible to consumers; size the pool
  for the number of tasks you want in flight.
* **Asynchronous-finish targets (fetch and acknowledge):** claiming marks the
  task YIELDED; it keeps its pool slot until the consumer calls
  `async.finish(ids, 'FINISHED' | 'FAILED', message)`. A task claimed but not
  finished, or never claimed, finishes as `TIMED_OUT` (failed, "Canceling due
  to time out") when `times_up` passes, and its slot is released. Re-queue it
  with `async.restart_task`. A late `async.finish` on a timed-out task is
  ignored silently.
* **Normal targets (fetch and forget, at most once):** claiming finishes the
  task (`processed` set, `finish_status` NULL); its slot is released on the
  orchestrator's next cycle. If the consumer dies after claiming, the task is
  gone.
* **Concurrent consumers** are safe on both kinds of target: in tests, 4
  consumers drained 20,000 tasks with every task delivered exactly once and
  the pool tracker back to zero.

Measured with `demo.stress_queue` in the pgflow console: 100,000 tasks, 4
consumer flow steps claiming 500 at a time with `get_tasks_wait`, two runs
each, every task delivered exactly once and the pool tracker back to zero:

| Target | Steady (median second) | Peak second | Aggregate |
|---|---|---|---|
| asynchronous finish (claim + `async.finish`) | 8,000–8,300 tasks/s | 9,100 | 6,800–7,000 |
| normal (fetch and forget) | 4,300–7,100 tasks/s | 8,900–9,100 | 5,100–5,900 |

For how this compares with PGMQ and other PostgreSQL queues, see
[Compared with other PostgreSQL-backed queues](#compared-with-other-postgresql-backed-queues).

### Things to know

* **Supply is paced by the orchestrator.** Claims free pool slots through
  the orchestrator (an internal query for fetch and forget, `async.finish` for
  acknowledged tasks), and only then are more READY tasks dispatched. After a
  burst, the orchestrator's first cycles can be slow until light maintenance
  re-analyzes `task_running` (see [Query plans after a burst](#query-plans-after-a-burst)); a consumer
  that gives up after a few empty polls can quit while work is still queued.
  Stop consumers when the work is done, not when a poll comes back empty.
* **`get_tasks_wait` commits.** The claim is committed before the tasks are
  returned, so the caller can't roll it back: on an asynchronous-finish target
  an abandoned claim times out; on a normal target it is lost.
* **Not supported:** `yield_upon_finish` and `track_yielded` (noted in the
  code; claimed tasks on an asynchronous-finish target always keep their pool
  slot until finished); the target and concurrency pool are assumed to be the
  same.

### Changes from the earlier version

Tests of the earlier `async.get_tasks(target, limit, timeout)` found, and this
version fixes:

* It waited inside the call, holding the caller's snapshot for up to the
  timeout (30 s by default) and so holding back vacuum of the tables the
  orchestrator depends on. It now never waits; `get_tasks_wait` commits
  between attempts.
* Concurrent consumers on a normal target failed with SQLSTATE 40001 ("tuple
  to be locked was already moved to another partition due to concurrent
  update"): a claim moves the row from `task_running` to `task_complete`, and
  `SKIP LOCKED` can't skip a row that moved. The claim now retries
  internally.
* Every claim on an asynchronous-finish target queued a malformed pool
  tracker update (`workers = workers -  WHERE ...`) that failed and was
  logged as a WARNING. Only claims that finish tasks queue one now.
* `processed` / `yielded` were stamped with the caller's transaction start,
  before the task was even pushed when the caller had waited; they are now the
  claim time.
* It polled once a second; `get_tasks_wait` polls every 0.1 s. With the
  other fixes, 4 consumers draining 20,000 tasks went from about 2,760 to
  7,700 tasks/s (fetch and forget) and from about 1,470 to 7,700 tasks/s
  (acknowledged).

## Monitoring

| Object | Shows |
|---|---|
| `async.v_server_info` | orchestrator status ("running (healthy)", "paused", "Not running", …), PID, uptime, loop timing, worker / pool / task counts (pending counted up to 100,001), longest-running task, and the oldest snapshot in the database (`oldest_snapshot_age`, `_kind`, `_pid`, `_user`, `_query`): while one is held, vacuum can't clean up after the orchestrator |
| `async.v_worker_info` | each worker slot and the task it is running |
| `async.v_concurrency_pool_info` | pool usage and the tasks holding slots |
| `async.v_target_status` | per-target counts for the last 24 hours |
| `async.task` | every task: query, timing, status, error, task_data |
| `async.server_log` | the orchestrator's log |
| `CALL async.tail()` / `async.tail_once()` | follow the log from psql |

| `async.minute_counts(since)` | finished and failed tasks per minute since `since` ([task counts](#task-counts)) |

```sql
SELECT server_status, loop_time, running_workers, pending_tasks FROM async.v_server_info;
SELECT task_id, target, processing_error FROM async.task WHERE failed AND processed > now() - interval '1 hour';
CALL async.tail('error');   -- follow log lines containing 'error' (Ctrl-C to stop)
```

### Task counts

`async.minute_counts(since)` returns finished and failed tasks per minute,
without reading the task history. The orchestrator counts each finished task
once into `async.task_minute`, and the function adds only the live tail (tasks
not counted yet), so it stays fast on a large history. The pgflow console's
dashboard and throughput chart use it.

```sql
SELECT * FROM async.minute_counts(date_trunc('minute', now()) - interval '59 minutes');
```

* **Housekeeping isn't counted.** Tasks at priority -99 (the maintenance
  VACUUMs, the counting task itself) are internal plumbing.
* **Counting follows a watermark.** Task ids are handed out in time order, so
  everything below the first unfinished task is done. Each count adds the
  finished tasks up to that point (at most 50,000 ids) and moves the
  watermark there; it writes nothing else. A long running or long queued task
  holds the watermark back, and the tasks after it are counted, in the minute
  they finished, once it's done. Meanwhile `minute_counts()` counts them on
  the fly, reading the tail from no more than an hour before `since`. The
  watermark only moves over ids whose transactions have ended, so tasks
  pushed by a transaction that commits later aren't missed.
* **It runs as a task.** About once a second, on the cycle that logs its
  statistics, the orchestrator queues `CALL async.count_tasks()` on `SELF` at
  priority -99 when one is due: 5 seconds since the last (1 while catching
  up), none still queued, and a task other than housekeeping waiting to be
  counted. An idle orchestrator queues none and goes to sleep.
* **On startup** the watermark moves to the newest task: tasks from before
  (including the ones cleaned up at startup) aren't counted.
* **Counts are kept 7 days** (heavy maintenance).
* **`async.first_task_since(ts)`** returns the first task id entered at or
  after `ts`, from the `task_id` index (`entered` has no index).

## Web console

The [pgflow console](https://github.com/merlinm/pgflow/tree/master/ui) is a
browser UI over PostgREST for both libraries. It shows orchestrator status,
targets and pools, workers and tasks, and the server log. It can pause,
resume, start and stop the orchestrator, edit the async configuration, test
target connections, cancel, finish, fail or restart tasks, and push ad-hoc
tasks. Access is role based (viewer / operator / admin), and passwords in
connection strings are masked for non-admins.

| | |
|---|---|
| ![Targets, pools, orchestrator settings](docs/screenshots/targets.png) | ![Task list](docs/screenshots/tasks.png) |
| Targets, concurrency pools, orchestrator settings | Tasks, filterable by state, target, flow, query and source |
| ![Server log](docs/screenshots/server-log.png) | ![Dashboard](docs/screenshots/dashboard.png) |
| Live server log | Dashboard |

## Performance

### What was measured

Measured on 2026-11-30 with the stress flows in the pgflow console
(`lib/flow/ui/sql/demo_flows.sql`), on an Apple M3 laptop running PostgreSQL
19 in Docker Desktop (8 CPUs, 8 GB, default `shared_buffers`), one workload at
a time, 100,000 tasks per run (two runs each). The target had 32 slots
(`DEMO_WIDE`); `async.control.workers` was 50, and the orchestrator ran with
`synchronous_commit` off (now the [`synchronous_commit`](#control-optional-every-field-optional)
setting's default). A pgflow console tab polled the
database (about one request a second) during most runs; since the console's
queries use the rollup and the index (see the pgflow console README), that
costs little.

Two different things are measured, and they are reported separately:

* **Processing rate:** tasks run and finished per second. Every task is a
  real query sent to a target connection through dblink; the orchestrator
  waits for the result, records it, and enforces pools and timeouts.
  Reported as the steady rate (the median of the per-second finish counts),
  the peak second, and the aggregate (tasks ÷ wall time, first push to last
  finish), which includes the first seconds of the burst (see
  [Query plans after a burst](#query-plans-after-a-burst)).
* **Push rate:** tasks put on the queue per second by `async.push_tasks()`.
  Queuing work does not get it done, so the push rate is not a throughput
  figure; it is listed because it is the fair counterpart to the "batched"
  numbers other queues publish (see below).

| Workload (100,000 tasks) | Steady | Peak second | Aggregate |
|---|---|---|---|
| `SELECT 0` tasks (`demo.stress_async_select`) | 9,200–9,800 tasks/s | 10,100–11,000 | 7,400–8,800 |
| same, push (`push_tasks`, 10 calls of 10,000) | | | 90,000–103,000 tasks/s (100,000 queued in about 1 s) |
| single-row `INSERT` tasks (`demo.stress_async_insert`) | 7,300–7,500 | 9,600–9,800 | 5,700 |
| queue mode, 4 consumers acknowledging (`demo.stress_queue`, `ack`) | 8,000–8,300 | 9,100 | 6,800–7,000 |
| queue mode, 4 consumers fetch and forget (`demo.stress_queue`, `fetch`) | 4,300–7,100 | 8,900–9,100 | 5,100–5,900 |
| flow: one node, 100,000 dynamic steps (`demo.stress_step_fanout`) | 6,800 | 7,800–7,900 | 4,700–5,000 |
| flow: 100,000 steps over a 100 node tree (`demo.stress_step_tree`) | 3,300–3,400 | 3,700 | 3,200–3,300 |
| flow: asynchronous finish, callbacks within 3 s (`demo.stress_async_callbacks`) | 2,500–2,700 | 3,200–3,400 | 2,100–2,300 |
| flow: 25,000 child flows, 4 tasks each (`demo.stress_subflows`) | 850–900 (about 220 child flows/s) | 1,100–1,200 | 840–920 |
| flow: per-hop latency on a 60 node chain (`demo.stress_dag_deep`) | about 4 ms per hop | | |
| orchestrator loop when idle | < 1 ms per cycle | | |

So **about 10,000 tasks per second is reachable for trivial tasks** on
modest hardware, with a single orchestrator, and flow keeps a third to two
thirds of that depending on the shape of the graph. Real tasks are usually
limited by the work they do, not by async.

### Rerunning it: `test/bench.sh` (async 5.0, pgflow 3.2)

pgflow's `test/bench.sh` runs these measurements as one script against any
database with a running orchestrator and the demo code (the console stack's,
by default; see pgflow's [Testing](https://github.com/merlinm/pgflow#testing)).
Everything is measured inside the server: rates and latencies from the
tasks' own timestamps, and the orchestrator's cycle from its own timer (the
`async.timer()` segments it logs to `async.server_log` every 0.1 s while it
works). Per-statement instrumentation such as `pg_stat_statements` is left
off on purpose: the orchestrator's statements take microseconds, and tracking
them would cost more than they do.

```bash
TASKS=100000 MARKDOWN=1 test/bench.sh
```

Measured on 2026-12-06, on the same laptop and Docker stack as above
(PostgreSQL 19.0, async 5.0, pgflow 3.2), one run each:

| Burst of 100,000 | Steady | Peak second | Aggregate | Per task | Orchestrator cycle (median) |
|---|---|---|---|---|---|
| `SELECT 0` tasks | 9,344 tasks/s | 10,176 | 7,697 | 107 µs | 3,289 µs (trk 683, fi4 592) |
| single-row `INSERT` tasks | 8,188 tasks/s | 9,824 | 7,229 | 122 µs | 3,598 µs (trk 801, alr 657) |
| queue mode, 4 consumers acknowledging | 8,544 tasks/s | 10,368 | 6,574 | 117 µs | 9,722 µs (alr 6,158, fi4 3,310) |
| asynchronous finish, 4 finisher sessions | 4,405 tasks/s | 5,609 | 4,321 | 227 µs | 2,558 µs (fi4 884, fi2 581) |
| flow: one node, 100,000 dynamic steps | 4,955 tasks/s | 5,344 | 3,796 | 202 µs | 6,229 µs (fi4 3,239, trk 804) |
| flow: 100,000 steps over a 100 node tree | 5,273 tasks/s | 6,596 | 4,819 | 190 µs | 5,220 µs (fi4 2,158, trk 774) |

* **Per task** is 1 ÷ the steady rate: the orchestrator's time per task, since
  for trivial tasks the single orchestrator is what limits the rate.
* **Orchestrator cycle** is one pass of its loop. Each pass dispatches and
  reaps up to a slot's worth of tasks (32 here), so a cycle of about 3.3 ms
  is about 100 µs per task. The two biggest segments of the median cycle are
  named in parentheses: `alr` and `trk` belong to dispatch, `fi2` to `fi4`
  to finishing, and `rp` to reaping.

| Latency, 200 single `SELECT 0` tasks 50 ms apart | Median | 95th percentile |
|---|---|---|
| push to start | 3.2 ms | 5.8 ms |
| push to finish | 4.1 ms | 7.1 ms |

| Dependency hops, a 60 node chain | Median | 95th percentile |
|---|---|---|
| one node's finish to the next one's | 1.6 ms | 3.8 ms |

Each latency task meets an idle orchestrator, so this is the time to wake up
and dispatch, not time spent waiting in a backlog. The hop time is pgflow's
cost between dependent nodes (down from about 4 ms in the earlier
measurement).

### Things that slowed it down

* **Long transactions near the task tables.** A task that polled
  `async.task_running` in a loop inside one transaction pinned an old snapshot;
  vacuum could not prune the dead rows the orchestrator produces, and reaping
  and finishing slowed about 100x (about 130 tasks/s). Commit between polls
  (procedures called with a top-level `CALL`, which is how async runs task
  queries, may `COMMIT`). The same applies to anything that waits inside a
  statement; this is why `async.get_tasks()` never waits (see
  [Queue mode](#queue-mode-tasks-without-a-query)).
* **Monitoring queries over the task history.** Dashboards that count or
  sort `async.task_complete` on every refresh compete with the orchestrator
  and get slower as history grows. Two causes found in the pgflow console:
  `async.interval_pretty()` was not declared `IMMUTABLE`, which stopped the
  planner from flattening views that use it, so "latest 100 tasks" sorted the
  whole table (4 s → 1.4 ms once fixed); and a per-minute chart that rescanned
  the table once per minute (2.4 s). async now keeps per-minute counts itself
  ([task counts](#task-counts)).
* **Vacuum truncating the busy tables.** `task_running`, `worker` and
  `concurrency_pool_tracker` shrink and grow back with every burst, and each
  time vacuum tried to give the empty pages back, which needs an exclusive
  lock on a table every cycle uses. Throughput fell to 30–70% for up to 15
  seconds at a time. async 4.0 turns `vacuum_truncate` off on the three
  tables.
* **Docker's 64 MB `/dev/shm`.** Parallel queries under load failed with
  `could not resize shared memory segment ... No space left on device`. Give
  the container more (`shm_size: 1g`).
* **Lost deferrals on older versions.** Before the reaper fix (see
  `lib/patches/PATCHES.md`), `flow.defer()` requests could be dropped under
  load, so sensors moved on early. Re-run the install scripts to upgrade.

### Query plans after a burst

This mostly matters for benchmarks: it takes an idle orchestrator hit by a
sudden burst of many thousands of tasks, which is rare in practical use, where
work arrives more evenly and `async.task_running` is rarely empty for long.

When `async.task_running` has been empty, the orchestrator's cached plans are
built for an empty table. A sudden burst of 100,000 tasks then runs on those
plans until the table is analyzed again: in one run dispatch took about
150 ms and reaping about 60 ms per cycle, holding throughput at about
155 tasks/s, then both fell to about 0.2 ms and throughput jumped to
12,000 tasks/s.

Light maintenance re-analyzes it, running `VACUUM ANALYZE async.task_running`
every `light_maintenance_sleep` while there is work. The default was 1 minute
before 2.0, then 5 seconds, and is 2 seconds since 4.0 (existing installs keep
their configured value). Measured with 5 seconds:

| `light_maintenance_sleep`, 100,000 `SELECT 0` | Aggregate tasks/s | Slow start |
|---|---|---|
| 1 minute (old default), 4 runs | 2,555–9,802, average 4,598 | 3 of 4 runs held at about 155 tasks/s for 20–30 s |
| 5 seconds (default), 6 runs | 6,049–8,500, average 6,974 | at most 4–6 slow seconds |
| manual `ANALYZE async.task_running` right after each push, 4 runs | 7,564–8,873, average 8,264 | none |

Peak per-second rates were the same in all three (about 10,000–12,000), and
the steady rates in the results above leave these seconds out. In the
100,000 task runs above, 1–6 seconds per run were slow this way. When
benchmarking, run `ANALYZE async.task_running` after pushing a large batch.

### A million tasks (async 3.2)

Measured on 2026-12-02 on the same laptop and Docker setup (PostgreSQL 19, 8
CPUs, 8 GB, `shared_buffers` 128 MB, `synchronous_commit` off), with
`demo.stress_async_select` pushing 1,000,000 `SELECT 0` tasks in one call, 100
workers, runs back to back with no manual vacuum in between (each run starts
with what the previous one left). These are **close to ideal conditions**:
the tasks do no work and run on the orchestrator's own server, so nearly all
the time is async's. Rates count only the `SELECT 0` tasks, as above.

| Target pool (`DEMO_WIDE`) | Steady | Peak second | Aggregate | Push |
|---|---|---|---|---|
| 32 slots (configured), 3 runs | 10,800–11,400 tasks/s | 12,200–12,400 | 8,900–10,000 | 87,000–92,000 tasks/s |
| 90 slots (`async.set_pool_limit`), 3 runs | 10,700–12,100 | 13,100–13,200 | 9,100–9,900 | 84,000–88,000 |
| 100 slots, every worker, 1 run | 11,000 | 13,200 | 8,700 | |

* **Leave workers to spare.** With the pool as large as `workers`, almost
  every worker stayed connected to the pool's target, and each task for
  another target (light maintenance's VACUUMs, the [task counts](#task-counts),
  flow's own nodes) took one over and reconnected it: about 40 reconnects in
  3 minutes, 8% off the steady rate and 12% off the aggregate. At 90 slots
  there was one reconnect in three runs.
* **Async 3.2's per-cycle accumulators** (see the version table) account for
  most of the gain over the 100,000 task runs above: on a 100 worker scratch
  server, 30% more tasks per second than 3.1.
* **Throughput dips when vacuum truncates the busy tables** (see
  [Things that slowed it down](#things-that-slowed-it-down)); with truncation
  off, what remains are dips to 70–85% for a second or so while a
  `VACUUM ANALYZE` of `task_running` runs.
* **Light maintenance every 2 seconds** did 8–9% better than every 5 (steady
  9,600 against 8,900 tasks/s, aggregate 8,400 against 7,700, in a later set
  of runs with more history): a vacuum costs about the same however much it
  has to remove (about 300 ms here, mostly reading the table and its
  indexes), so smaller, more frequent ones keep the tables smaller. Every
  second did no better than every 2.
* **A snapshot held open elsewhere** (one `SELECT pg_sleep()` in the same
  database for the whole run) brought 200,000 tasks down from about 3,100
  tasks/s in the first 10 seconds to 176 in the last, 335 tasks/s overall:
  vacuum can't remove dead rows while a snapshot older than them is held, and
  the small, constantly updated `worker` and `concurrency_pool_tracker` tables
  suffer most. How often light maintenance runs makes no difference then (the
  vacuums have nothing they're allowed to remove). `v_server_info` shows the
  oldest snapshot (`oldest_snapshot_age`) so the cause can be found.

### Compared with other PostgreSQL-backed queues

Every project measures something different, on different hardware, so the
figures below give a sense of scale, not a ranking. To compare like with like,
match each async style to its closest peers. The async figures are the 100,000
task runs above (steady rate, 8 CPU laptop, PostgreSQL in Docker Desktop, one
orchestrator).

**Message queues: put a message on a queue, consumers take it off.** The peer
of async's queue mode (tasks without a routine, styles 3 and 4).

| System | Published figure | Conditions |
|---|---|---|
| async, queue mode | 8,000–8,300 tasks/s claimed and acknowledged; 4,300–7,100 fetch and forget | 4 consumers claiming 500 at a time with `get_tasks_wait` |
| PGMQ | about 7,000 msgs/s | 50 producers sending and 100 consumers reading one message at a time, 16 vCPU / 32 GB [4] |
| PGMQ | about 30,000 msgs/s read | 10 consumers reading 100 at a time, same instance [4] |
| PGMQ | about 11,100 msgs/s | 100,000 messages read and deleted by 100 workers, 2 CPU / 2 GB [8] |
| PGMQ | about 4,900 msgs/s sustained | a 5,000 msgs/s production load test, not a ceiling [5] |

async's queue mode lands in the same range as PGMQ's one-at-a-time figures
with a fraction of the consumers, while also enforcing a concurrency limit and
recording every task's outcome. PGMQ pulls ahead when consumers read large
batches; in async, every claimed task still passes through the single
orchestrator (dispatch before it can be claimed, a slot release after), which
caps the rate at about the orchestrator's own speed.

**Job queues: each job runs a handler.** The peer of async with a routine
(style 1), where async itself runs every task. The job queues' figures use
no-op handlers in worker processes; each async task is a real SQL statement
sent over a dblink connection and reaped.

| System | Published figure | Conditions |
|---|---|---|
| async, with a routine | 9,200–9,800 tasks/s (`SELECT 0`); 7,300–7,500 (single-row `INSERT`) | 32 worker connections, one orchestrator |
| Graphile Worker | about 15,600 jobs/s | no-op jobs, Node.js workers and database on one busy machine [1]; the project describes over 10,000 jobs/s as reachable on PostgreSQL [2] |
| Oban | about 17,700 jobs/s peak (1 million jobs in 57 s) | one queue, one node, the project's own benchmark [6] |
| Oban | about 7,100 jobs/s | "pure queue overhead" test in a third-party (BullMQ) comparison [7] |
| PgQueuer | about 6,400–18,000 jobs/s | depending on concurrency, driver and hardware [9] |
| Que | about 7,700 jobs/s | Ruby workers on a 32 vCPU AWS c3.8xlarge, an older benchmark [3] |

async sits within the range of the dedicated job queues even though each of
its tasks does a round trip to a database connection and back. The job queues
scale by adding worker processes; async scales up to one orchestrator's cycle
rate, and past that by giving tasks more work per round trip.

**Putting work on the queue.** Several projects also publish batched figures,
which mostly measure inserting rows:

| System | Published figure |
|---|---|
| async `push_tasks` | 90,000–103,000 tasks/s (10 calls of 10,000) |
| PGMQ | over 150,000 msgs/s written by 20 writers in batches of 100 [4] |
| Oban | about 89,600 jobs/s, 10 concurrent bulk inserters [7] |
| Graphile Worker | about 183,000 jobs/s executed with batched job creation [1] |

Queuing work doesn't get it done, so these figures are the counterpart of
async's push rate, not of its processing rate.

**Workflows.** pgflow, on top of async, keeps a third to two thirds of the
async rate depending on the graph's shape (6,800 steps/s fanned out from one
node, about 3,300 over a 100 node tree, about 220 child flows/s), because
every step also updates its flow's bookkeeping. We found no published
throughput figures for comparable PostgreSQL-native workflow engines to set
next to these.

Things to keep in mind:

* **async has one orchestrator.** Its ceiling is the orchestrator's cycle time
  times the tasks it can dispatch and reap per cycle, not the number of
  workers or consumers. More slots per target and faster single-core
  performance raise it.
* **Real work dominates.** The figures here are for tasks that do almost
  nothing. Once tasks do real work, throughput is bounded by that work, not
  by any of these systems.

[1]: https://worker.graphile.org/docs/performance "Graphile Worker: Performance"
[2]: https://worker.graphile.org/docs/scaling "Graphile Worker: Scaling"
[3]: https://github.com/gocardless/queue-shootout "GoCardless queue-shootout"
[4]: https://postgresweekly.com/link/148955/web "Could we build a message queue that can scale to Twitter… on Postgres? (Tembo, PGMQ)"
[5]: https://dev.to/michael_sun_18a5c4c96768d/postgres-skip-locked-at-5k-messagessecond-vs-rabbitmq-our-production-benchmark-numbers-36h "Postgres SKIP LOCKED at 5K messages/second vs RabbitMQ"
[6]: https://getoban.pro/articles/one-million-jobs-a-minute-with-oban "One million jobs a minute with Oban"
[7]: https://bullmq.io/articles/benchmarks/bullmq-elixir-vs-oban/ "BullMQ (Elixir) vs Oban benchmarks"
[8]: https://www.stork.ai/blog/your-next-message-queue-is-postgres "Your next message queue is Postgres"
[9]: https://janbjorge.github.io/pgqueuer/comparisons/benchmarks/ "PgQueuer: benchmarks"

### Finish messages (async 5.0)

When `async.finish()` (or `async.defer()`, `async.cancel()`) is called from
anywhere but the orchestrator, typically the callback of an
asynchronous-finish task, the request has to reach the orchestrator. Before
5.0 it was pushed as an internal task, which doubled the task rows of every
asynchronous finish: in one production install 19.7 million of 40 million
finished tasks were finish requests. Since 5.0 it's a row in one of two
append-only tables, `async.finish_message_0` and `_1`:

* **Nothing is updated or deleted.** The orchestrator applies each message
  exactly once by remembering the transaction snapshot it last read with:
  each cycle applies the messages whose transaction committed since. (A
  sequence id can't do this: ids are handed out at insert, but transactions
  commit in another order.) The tables never hold a dead row and aren't
  vacuumed.
* **Rotation reclaims the space.** `async.finish()` writes to the table for
  the current hour (hours since the epoch, so every time zone agrees), and in
  the second half of the hour the orchestrator truncates the other one, with
  `NOWAIT` so it never waits on a lock: a writer still open from the previous
  hour, a backup or any other reader just makes it try again a second later.
  Under the lock it applies the table's remaining messages before emptying it.
  The timing is fixed, not configuration (`async.finish_message_maintenance()`).
* **Logged, not unlogged**, so a committed finish survives a crash and
  reaches a standby.

Measured with `demo.stress_async_finish` (30,000 tasks finished by 4 outside
sessions, one `async.finish()` and commit each): about 3,840 tasks/s, against
about 3,290 before (noisy runs, on the laptop of the measurements above).

## Current state and open research

A frank view of where async stands (5.0, December 2026): what is solved, what
is mitigated, and what is still open.

* **Bloat is the principal weakness.** The orchestrator updates a few small
  tables (`task_running`, `worker`, `concurrency_pool_tracker`) many thousands
  of times a second, and they stay fast only while vacuum keeps up.
  Interrupt maintenance during high volume execution (a long transaction or
  held snapshot anywhere in the database, a vacuum that can't get its lock or
  falls behind) and dead rows pile up: performance goes into the tank within
  minutes. In one measurement a single held snapshot took a run from 3,100
  tasks/s to 176 (see [A million tasks](#a-million-tasks-async-32)).
  * *Mitigated:* light maintenance vacuums the hot tables every 2 seconds
    while there is work; `vacuum_truncate` is off on them; unfinished tasks
    live in their own partition; `async.v_server_info` shows the oldest
    snapshot and who holds it. Since 5.0, asynchronous finishes no longer
    pass through the task tables at all (in one production install they
    were half of all task rows): they're
    [finish messages](#finish-messages-async-50), which never leave a dead
    row.
  * *Open:* async can't vacuum past a snapshot it doesn't own, so the hazard
    is operational as much as technical. Research directions: less churn per
    task on the hot tables, earlier detection and alerting when the snapshot
    horizon stalls, and keeping long-running workloads off the orchestration
    database. Until then, for high volume, run async on a dedicated database
    (better, a dedicated server), and set `idle_in_transaction_session_timeout`
    there.
* **Retention runs inline.** Finished tasks are kept for `task_keep_duration`
  (30 days by default) and purged by heavy maintenance (daily). The purge is a
  `DELETE` inside the orchestrator's cycle, so the cycle stops while it runs,
  and the delete itself leaves dead rows in `task_complete`. It arguably
  ought to be a task, scheduled and throttled like any other work.
  Partitioning finished tasks by time, so retention drops a partition instead
  of deleting rows, is an idea under consideration.
* **One orchestrator.** An advisory lock keeps a single orchestrator running,
  and there is no failover. If it stops, pushes still succeed but nothing runs
  until it's restarted (pg_cron or an external loop does that). Because all
  of its state is in the database, failover is mostly a question of who holds
  the lease and how tasks in flight are reconciled. This is an open area of
  research.
* **Tasks in flight when the orchestrator fails are presumed failed.** High
  availability for the database itself is a solved problem (replication,
  managed failover) and async doesn't reinvent it. What remains is the effect
  on work: when the orchestrator restarts, after a crash or a failover, every
  task it had in flight is marked failed and processing continues from there.
  That's conservative on purpose, because at that point the orchestrator's
  view and reality can disagree in either direction:
  * a target backend doesn't notice its dblink client is gone until it next
    talks to it, so a long statement can still run to the end and commit
    after its task was marked failed (`client_connection_check_interval`
    narrows that window but doesn't close it);
  * with asynchronous replication, a promoted standby can lose the
    orchestrator's record of a dispatch or a finish while the target kept the
    work;
  * an asynchronous task holds no connection, so it can carry on through the
    restart and report back against a task already failed.

  Finish messages add one small effect of their own: the orchestrator saves
  how far it has read every few seconds, so after a restart the messages of
  those last seconds are applied again. For finished tasks that does
  nothing; a deferral or pause of a task back in the queue is applied twice,
  which delays it.

  Doing better is possible but complex, and how much it helps depends heavily
  on the kind of task, so the likely direction is to give clients the
  controls rather than solve it in general. The current behaviour meets the
  needs seen so far; more field experience is needed to judge whether any of
  this is worth its complexity. Ideas under consideration, none of them
  built:
  * *Retry on orchestrator failure,* opt-in per task or target, for idempotent
    work (refreshes, recomputes, upserts by natural key), which is most
    database maintenance.
  * *Confirm the original is dead before retrying.* Tagging each task's
    connection (`application_name` carrying the task id) would let recovery
    find stragglers in the target's `pg_stat_activity` and end or wait for
    them, so a retry never runs alongside the original.
  * *An idempotency key:* the task id passed to the target, which records it
    in the same transaction as its work. A retry of work that already
    committed then answers "already completed", and recovery can ask the
    target what happened instead of presuming. This leans on targets being
    PostgreSQL, with transactions next to the work.
  * *Late completions recorded* rather than dropped, when an asynchronous
    task that recovery failed reports in.

  Until then, clients should be prepared for a task to fail when its work
  actually happened: either accept the work a second time (make it
  idempotent) or detect and reject it. Work with side effects outside the
  database stays the client's to reconcile in any case.
* **Query plans are mostly mitigated.** The orchestrator's hot queries run on
  tables whose size swings from empty to hundreds of thousands of rows, and a
  plan cached at one size can be badly wrong at the other. The checks known to
  go wrong now plan with real values (`EXECUTE ... USING`), and light
  maintenance re-analyzes `task_running`. Benchmark surges, thousands of tasks
  pushed on an idle orchestrator, exercise this hardest (see
  [Query plans after a burst](#query-plans-after-a-burst)). In production,
  work tends to arrive and drain more gradually. pgflow's `steps_to_flow`
  lets flows be gated before their nodes reach any target.
* **Polling.** The orchestrator polls `dblink_is_busy()` and request latches;
  an idle cycle costs under a millisecond. For the target scale (fleets of
  dozens to hundreds of databases) this hasn't been the constraint;
  the start and finish rate is.
* **PostgreSQL targets only.** Deliberate; see
  [Why do this in the database?](#why-do-this-in-the-database)

## FAQ

**Q: What dependencies does async need to run? Will it run on cloud managed
platforms?**

A: Async depends heavily on dblink to process queries in the background. Any
platform that provides dblink should work, including the major cloud
platforms. pg_cron is also helpful, since it can host the `main()` process.
Without it, an external process that connects to the database and runs
`main()` is needed (see [Running the orchestrator](#running-the-orchestrator)).

**Q: What is the minimum version of postgres async can run on?**

A: PostgreSQL 16, whose syntax the scripts use (subqueries in `FROM`
without an alias). It's tested on 16 and 19.

**Q: My server ran out of memory?**

A: JIT compilation has been known to leak memory in some configurations, so
`async.main()` turns JIT off for its own session. If other sessions leak and
crash, try disabling JIT for them as well. (PostgreSQL 19 disables JIT by
default.)

**Q: Can async run on its own database, or does it have to run on my normal
database?**

A: Either, and a third option sits between them: inside an existing
application database, as a standalone database on an existing server, or on a
fully standalone server. See [Where to install it](#where-to-install-it) for
the trade-offs.

**Q: How fast is async? Aren't databases slow?**

A: On a laptop, a single orchestrator processes about 10,000 trivial tasks
per second, and queues about 100,000 per second (see
[Performance](#performance)). Real tasks are usually limited by the work they
do. It isn't designed to be a zero-latency messaging queue or to scale to
millions of concurrent tasks. Unless the tasks are extremely short, it scales to a very
large amount of work distributed across multiple servers, and is unlikely to
be the bottleneck. It benefits greatly from fast CPUs, and doesn't need much
storage or memory unless a long task history is kept.

**Q: Why build a query processing queue in a database? Is this sorcery? Are you
insane? Why not use an established orchestration engine such as Airflow?**

A: Orchestrating postgres queries from postgres itself leads to simplicity,
and allows deep exploitation of database mechanics. Databases are highly
concurrent engines that simplify some of the most important parts of
development: concurrent management of data structures, sophisticated indexing
strategies and more. The author feels SQL is best suited to the problem domain,
given that most queue and orchestration platforms log externally anyway. Also,
the elegance of the state machine and the log being the same data structure is
very subtle, but powerful once realized. See
[Why do this in the database?](#why-do-this-in-the-database) for more, and
[Current state and open research](#current-state-and-open-research) for the
trade-offs.

**Q: Is async available as an extension?**

A: Yes, for self-managed servers: see
[installation mode 5](#5-as-an-extension-self-managed-servers). But extensions
presume the server runs on a platform with direct filesystem access, which
rules them out on hosted platforms such as RDS and Cloud SQL. That's why the
plain SQL scripts are the primary distribution. External package management
is, IMNSHO, one of the great unsolved problems of postgres.

## License

See [LICENSE](LICENSE).
