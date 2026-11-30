# pgasync: run PostgreSQL commands in the background through dblink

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
* [Requirements](#requirements)
* [Installation](#installation)
* [Running the orchestrator](#running-the-orchestrator)
* [Configuration](#configuration)
* [Running tasks](#running-tasks)
* [Task lifecycle](#task-lifecycle)
* [Monitoring](#monitoring)
* [Web console](#web-console)
* [Performance](#performance)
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

## Requirements

* **PostgreSQL 14 or later** for the server library (`async_server.sql` uses
  `CREATE OR REPLACE TRIGGER`). Tested on PostgreSQL 16 and 19.
* **`dblink`**. `async.sql` runs `CREATE EXTENSION IF NOT EXISTS dblink` itself.
* **Connection strings that can reach each target** from the server, and that
  let the server reach itself (`self_connection_string`). Non-superuser dblink
  connections must authenticate with a password.
* **Optional: `pg_cron`**, to keep the orchestrator running.

## Installation

The library comes in two parts:

| File | Install on | Purpose |
|---|---|---|
| `async.sql` | every database that uses async (server and clients) | types, client API (`push_tasks`, `finish`, `defer`, …) |
| `async_server.sql` | the orchestration server only | tables, orchestrator, maintenance |
| `async_ui.sql` | the orchestration server (optional) | monitoring views and helpers (`v_server_info`, `tail`, …) |

The scripts are idempotent: tables are created once, and functions and views are
replaced on every run. Install the files in this order, as the role that will
own the `async` schema and run the orchestrator.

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
psql -d mydb -v ON_ERROR_STOP=1 -f async.sql -f async_server.sql -f async_ui.sql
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
psql -d orchestrator -f async.sql -f async_server.sql -f async_ui.sql

# each database that pushes or finishes tasks (client)
psql -d appdb -f async.sql
psql -d appdb -c "SELECT async.server('host=orch.internal dbname=orchestrator user=... password=...')"
```

* **Clients:** in a client database, `async.push_tasks()`, `async.finish()`,
  `async.defer()` and `async.get_tasks()` forward to the server over dblink.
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

`dist/extension` contains PGXS packaging. It needs filesystem access to the
server, so it isn't an option on most managed cloud platforms.

```sh
cd dist && ./build.sh
(cd extension/server && make install)      # PG_CONFIG=... if needed
(cd extension/client && make install)
```

```sql
CREATE EXTENSION dblink;   -- first: the scripts can't create it themselves
                           -- inside CREATE EXTENSION ("nested CREATE EXTENSION")
CREATE EXTENSION async;          -- server database
CREATE EXTENSION async_client;   -- client databases
```

Things to know about the extension packaging:

* **dblink must already exist.** Adding `requires = 'dblink'` to the `.control`
  files would let `CREATE EXTENSION async CASCADE` do it in one step.
* **Backups miss extension table data.** `pg_dump` doesn't dump the data of
  tables created by an extension unless they're registered with
  `pg_extension_config_dump()`, so the configuration and task history would be
  missing from logical backups.
* **There are no upgrade scripts yet.** Only version 1.0 exists.

### 6. Managed cloud (RDS, Cloud SQL, Azure, …)

Use mode 2 or 3 with the plain scripts:

* **dblink** is available on the major platforms; enable it with
  `CREATE EXTENSION dblink`, or let `async.sql` do it.
* **Passwords:** the orchestrator is usually not a superuser there, so every
  connection string, including `self_connection_string`, needs a password.
* **pg_cron**, where offered, is the easiest way to keep the orchestrator
  running.

### Upgrading

Re-run the scripts in the same order. Functions and views are replaced in place.
Tables are only created on a fresh install, so table changes between
versions have to be applied separately.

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
| `light_maintenance_sleep` | 1 minute | interval for light maintenance |
| `heavy_maintenance_sleep` | 24 hours | interval for heavy maintenance (purging old tasks, …) |
| `self_target` | `async.self` | name of the internal target the orchestrator uses for its own work |
| `self_connection_string` | `host=localhost user=<owner> dbname=<db>` | how the orchestrator connects to its own database |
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
| `connection_string` | required | libpq connection string used by dblink |
| `max_concurrency` | 8 | the target's own concurrency pool size |
| `asynchronous_finish` | false | a task isn't complete when its query returns; something must call `async.finish()` |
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
| `query` | the SQL to run (required) |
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
| `async.get_tasks(target, limit, timeout)` | for tasks with no query: hand them to an external worker, which must then `finish` them |

All of these also work from a client database (they forward to the server).

## Task lifecycle

```
READY ──► RUNNING ──► FINISHED   (finish_status FINISHED / FAILED / TIMED_OUT / CANCELED / DOA)
                 └──► YIELDED ──► FINISHED   (asynchronous finish: waiting for async.finish())
      ◄── DEFERRED (eligible again after the deferral interval)
```

`async.task_execution_state(task)` returns `READY`, `RUNNING`, `YIELDED` or
`FINISHED`; `finish_status` records how a finished task ended.

## Monitoring

| Object | Shows |
|---|---|
| `async.v_server_info` | orchestrator status ("running (healthy)", "paused", "Not running", …), PID, uptime, loop timing, worker / pool / task counts, longest-running task |
| `async.v_worker_info` | each worker slot and the task it is running |
| `async.v_concurrency_pool_info` | pool usage and the tasks holding slots |
| `async.v_target_status` | per-target counts for the last 24 hours |
| `async.task` | every task: query, timing, status, error, task_data |
| `async.server_log` | the orchestrator's log |
| `CALL async.tail()` / `async.tail_once()` | follow the log from psql |

```sql
SELECT server_status, loop_time, running_workers, pending_tasks FROM async.v_server_info;
SELECT task_id, target, processing_error FROM async.task WHERE failed AND processed > now() - interval '1 hour';
CALL async.tail('error');   -- follow log lines containing 'error' (Ctrl-C to stop)
```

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

Measured on PostgreSQL 16 in a small container, one workload at a time (the
stress flows in the pgflow console's `sql/demo_flows.sql`):

| Workload | Throughput |
|---|---|
| 10,000 raw `SELECT 0` tasks, 32 slot target | ~890 tasks/s |
| 2,000 flow steps, 32 slot target | ~870 tasks/s |
| 1,000 asynchronous-finish tasks completed by callbacks | ~290 tasks/s |
| orchestrator loop when idle | < 1 ms |

## FAQ

**Q: What dependencies does async need to run? Will it run on cloud managed
platforms?**

A: Async depends heavily on dblink to process queries in the background. Any
platform that provides dblink should work, including the major cloud
platforms. pg_cron is also helpful, since it can host the `main()` process.
Without it, an external process that connects to the database and runs
`main()` is needed (see [Running the orchestrator](#running-the-orchestrator)).

**Q: What is the minimum version of postgres async can run on?**

A: The server library needs PostgreSQL 14, because it uses
`CREATE OR REPLACE TRIGGER`; stored procedures arrived in 11. It's tested on 16
and 19.

**Q: My server ran out of memory?**

A: JIT compilation has been known to leak memory in some configurations, so
`async.main()` turns JIT off for its own session. If other sessions leak and
crash, try disabling JIT for them as well. (PostgreSQL 19 disables JIT by
default.)

**Q: Can async run on its own database, or does it have to run on my normal
database?**

A: Either. Async is designed to run inside an existing database or on a
dedicated one; see [Installation](#installation). Each approach has
obvious benefits, depending on circumstances.

**Q: How fast is async? Aren't databases slow?**

A: Async should handle hundreds to thousands of tasks per second (see
[Performance](#performance)), perhaps tens of thousands on good hardware. It
isn't designed to be a zero-latency messaging queue or to scale to millions of
concurrent tasks. Unless the tasks are extremely short, it scales to a very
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
very subtle, but powerful once realized.

**Q: Is async available as an extension?**

A: Yes, for self-managed servers: see
[installation mode 5](#5-as-an-extension-self-managed-servers). But extensions
presume the server runs on a platform with direct filesystem access, which
rules them out on hosted platforms such as RDS and Cloud SQL. That's why the
plain SQL scripts are the primary distribution. External package management
is, IMNSHO, one of the great unsolved problems of postgres.

## License

See [LICENSE](LICENSE).
