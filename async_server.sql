/* Standard routines and structures for asynchronous processing.   Intended
 * to be standalone module.  More or less a glorified wrapper to dblink(), 
 * but facilitates background query processing to arbitrary targets.
 * 
 */

/* PostgreSQL 16 or later: the libraries use its syntax (subqueries in FROM
 * without an alias, any_value()), so refuse older servers up front rather
 * than failing partway through
 */
DO
$pg_version$
BEGIN
  IF current_setting('server_version_num')::INT < 160000
  THEN
    RAISE EXCEPTION 'async needs PostgreSQL 16 or later; this server is %',
      current_setting('server_version');
  END IF;
END;
$pg_version$;

/* Refuses to load over an existing install that still needs its upgrade
 * file: async_upgrade.sql must be loaded before async_server.sql (see
 * "Upgrading" in README.md).  _major is this file's major version; keep it equal to the
 * version stamp at the end of the file (dist/build.sh checks).
 */
DO
$version_check$
DECLARE
  _major INT := 5;
  _installed TEXT;
BEGIN
  IF to_regclass('async.control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  SELECT version INTO _installed FROM async.control;

  IF COALESCE(split_part(_installed, '.', 1)::INT, 1) < _major
  THEN
    RAISE EXCEPTION 'async % is installed (server): load async_upgrade.sql before async_server.sql to upgrade it to %.x',
      COALESCE(_installed, '1.0'), _major;
  END IF;
END;
$version_check$;

DO
$bootstrap$
BEGIN

BEGIN
  UPDATE async.client_control SET client_only = false;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Please install client library first';
  RETURN;
END;

BEGIN
  PERFORM 1 FROM async.control LIMIT 0;
  RETURN;
EXCEPTION WHEN undefined_table THEN NULL;
END;


CREATE TABLE async.control
(
  enabled BOOL DEFAULT true,
  workers INT DEFAULT 100,
  idle_sleep FLOAT8 DEFAULT 0.1,
  heavy_maintenance_sleep INTERVAL DEFAULT '24 hours'::INTERVAL,
  task_keep_duration INTERVAL DEFAULT '30 days'::INTERVAL,
  default_timeout INTERVAL DEFAULT '1 hour'::INTERVAL,
  advisory_mutex_id INT DEFAULT 0,

  self_target TEXT DEFAULT 'async.self', 
  self_connection_string TEXT DEFAULT NULL,
  self_concurrency INT DEFAULT 4,

  last_heavy_maintenance TIMESTAMPTZ,
  running_since TIMESTAMPTZ,
  paused BOOL NOT NULL DEFAULT false,
  pid INT, /* pid of main background process */
  busy_sleep FLOAT8 DEFAULT 0.0001,

  light_maintenance_sleep INTERVAL DEFAULT '2 seconds'::INTERVAL,
  last_light_maintenance TIMESTAMPTZ,

  default_concurrency_pool_workers INT DEFAULT 4,

  /* called upon async start up */
  startup_routines TEXT[],

  /* called upon on async loop */
  loop_routines TEXT[],

  version TEXT DEFAULT '1.0',

  debug_log BOOL DEFAULT false,

  /* synchronous_commit for the orchestrator's own transactions, applied by
   * async.main() at startup.  NULL leaves the server/database/role setting
   * alone.  'off' (the default for new installs) means a crash can lose the
   * last fraction of a second of orchestrator bookkeeping, which startup
   * cleanup reconciles; work on targets and client calls are unaffected.
   */
  synchronous_commit TEXT DEFAULT 'off'
    CHECK (synchronous_commit IN ('on', 'off', 'local', 'remote_write', 'remote_apply'))
);

CREATE UNIQUE INDEX ON async.control((1));
INSERT INTO async.control DEFAULT VALUES;

CREATE TABLE async.target
(
  target TEXT PRIMARY KEY,
  max_concurrency INT DEFAULT 8,
  connection_string TEXT,
  asynchronous_finish BOOL DEFAULT false,
  default_timeout INTERVAL,
  /* if true, yielded threads will not release concurrency slot */
  concurrency_track_yielded BOOL DEFAULT false 
);


 
CREATE TABLE async.task
(
  task_id BIGSERIAL,
  target TEXT REFERENCES async.target ON UPDATE CASCADE ON DELETE CASCADE,
  priority INT DEFAULT 0,
  entered TIMESTAMPTZ DEFAULT clock_timestamp(), 
  
  consumed TIMESTAMPTZ, 
  processed TIMESTAMPTZ, 
  
  /* for 'asynchronous finish' tasks, the time submitting query resolved */
  yielded TIMESTAMPTZ,
  finish_status async.finish_status_t,
  source TEXT,
  
  query TEXT,
  failed BOOL,
  processing_error TEXT,
  
  /* if true, task is only considered processed via external processing */
  asynchronous_finish BOOL,


  /* tasks not finished at this time will cancel */
  times_up TIMESTAMPTZ,
  task_data JSONB,  /* opaque to hold arbitrary data */

  concurrency_pool TEXT,

  manual_timeout INTERVAL,

  /* this task is counted for purposes of determining how many threads are 
   * running in a concurrency pool
   */
  tracked BOOL,

  track_yielded BOOL,

  /* task has been delayed until after this time (if not null) */
  eligible_when TIMESTAMPTZ,

  /* yield, not finish, when task finishes */
  yield_upon_finish BOOL
) PARTITION BY LIST(processed);

CREATE TYPE async.task_execution_state_t AS ENUM
(
  'READY',
  'RUNNING',
  'YIELDED',
  'FINISHED'
);

CREATE OR REPLACE FUNCTION async.task_execution_state(t async.task) 
  RETURNS async.task_execution_state_t AS
$$
  SELECT 
    CASE 
      WHEN t.processed IS NOT NULL THEN 'FINISHED'
      WHEN t.consumed IS NULL AND t.yielded IS NULL THEN 'READY'
      WHEN t.yielded IS NOT NULL THEN 'YIELDED'
      WHEN t.consumed IS NOT NULL AND t.yielded IS NULL THEN 'RUNNING'
    END::async.task_execution_state_t;
$$ LANGUAGE SQL IMMUTABLE;


/* vacuum_truncate off on the orchestrator's hot tables: they shrink and
 * grow back with every burst, and vacuum's truncation needs an exclusive
 * lock on a table every orchestrator cycle uses, which stalled processing
 * for seconds at a time (async 4.0).
 */
CREATE TABLE async.task_running PARTITION OF async.task FOR VALUES IN (NULL)
  WITH (vacuum_truncate = off);
CREATE UNIQUE INDEX ON async.task_running(task_id);

CREATE TABLE async.task_complete PARTITION OF async.task DEFAULT;
CREATE UNIQUE INDEX ON async.task_complete(task_id);


/* supports fetching eligible tasks */
CREATE INDEX ON async.task_running(concurrency_pool, priority, entered) 
WHERE 
  async.task_execution_state(task_running) = 'READY';

/* supports fetching queued non-query tasks */
CREATE INDEX ON async.task_running(concurrency_pool, priority, entered) 
WHERE 
  async.task_execution_state(task_running) = 'RUNNING'
  AND query IS NULL;

/* look up expired tasks.  Times up qual is to prevent index being used for
 * any other purpose.
 */
CREATE INDEX ON async.task_running(times_up)
  WHERE 
    async.task_execution_state(task_running) IN('READY', 'RUNNING', 'YIELDED')
    AND times_up IS NOT NULL;


CREATE INDEX ON async.task_running(source)
  WHERE 
    async.task_execution_state(task_running) = 'READY'
    AND source = 'async.internal_query';
    
CREATE UNLOGGED TABLE async.worker
(
  slot INT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,

  target TEXT REFERENCES async.target,
  task_id INT,
  running_since TIMESTAMPTZ
) WITH (vacuum_truncate = off);

/* initialized from configuration */
CREATE TABLE async.concurrency_pool
(
  concurrency_pool TEXT PRIMARY KEY,
  max_workers INT DEFAULT 8
);

CREATE UNLOGGED TABLE async.concurrency_pool_tracker
(
  concurrency_pool TEXT PRIMARY KEY,
  workers INT,
  max_workers INT DEFAULT 8
) WITH (vacuum_truncate = off);

CREATE INDEX ON async.concurrency_pool_tracker(
  concurrency_pool, workers, max_workers)
WHERE workers < max_workers;

CREATE TABLE async.server_log
(
  server_log BIGSERIAL PRIMARY KEY,
  happened TIMESTAMPTZ DEFAULT clock_timestamp(),
  level TEXT,
  message TEXT
);

CREATE INDEX ON async.server_log(happened);



CREATE UNLOGGED TABLE async.request_latch
(
  request_latch_id BIGSERIAL PRIMARY KEY,
  ready TIMESTAMPTZ
);

/* for deletions */
CREATE INDEX ON async.request_latch((1)) WHERE ready IS NOT NULL;

/* finished / failed task counts per minute; see async.count_tasks() */
CREATE TABLE async.task_minute
(
  minute TIMESTAMPTZ PRIMARY KEY,
  finished BIGINT NOT NULL DEFAULT 0,
  failed BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE async.task_count_state
(
  only_row BOOL PRIMARY KEY DEFAULT true CHECK (only_row),
  hi BIGINT NOT NULL,           /* tasks below are counted */
  last_run TIMESTAMPTZ,
  behind BOOL NOT NULL DEFAULT false,
  safe_seq BIGINT,              /* ids up to here are safe to count */
  sample_seq BIGINT,            /* the sample waiting to become safe */
  sample_xid XID8,
  sample_at TIMESTAMPTZ,
  queued_id BIGINT              /* the last counting task queued */
);

INSERT INTO async.task_count_state(hi) VALUES (1);


CREATE TYPE async.routine_type_t AS ENUM
(
  'STARTUP',
  'LOOP'
);

/* Finish messages: async.finish() called from outside the orchestrator
 * (callbacks for asynchronous-finish tasks, cancels, defers) records its
 * request here for the orchestrator to apply.  Before 5.0 these were
 * internal 'async.finish' tasks in async.task, which made every asynchronous
 * finish cost a second task: a push into task_running, a move to
 * task_complete and, a month later, a retention delete, all on the tables
 * that bloat.
 *
 * The tables are append-only.  Nothing is updated or deleted, so they never
 * hold a dead row and need no vacuum; the orchestrator remembers how far it
 * has read by transaction snapshot (see async.run_finish_messages()).  Space
 * is reclaimed by rotation: async.finish() writes to finish_message_<hour % 2>
 * (hours since the epoch), and the other table is truncated in the second
 * half of the hour, when nothing should still be writing to it (see
 * async.finish_message_maintenance()).
 * Two plain tables rather than partitions of one: truncating a partition
 * takes a strong lock on the parent, which every writer holds.
 *
 * Logged, not unlogged: an unlogged table loses committed finishes in a
 * crash and doesn't reach a standby, so the tasks would be presumed failed
 * although their work happened.
 */
CREATE TABLE async.finish_message_0
(
  xid XID8 NOT NULL DEFAULT pg_current_xact_id(),  /* top-level transaction */
  task_id BIGINT NOT NULL,
  status async.finish_status_t NOT NULL,
  error_message TEXT,
  duration INTERVAL
) WITH (autovacuum_enabled = false);

CREATE INDEX finish_message_0_xid_idx
  ON async.finish_message_0(xid);

CREATE TABLE async.finish_message_1
(
  LIKE async.finish_message_0 INCLUDING DEFAULTS
) WITH (autovacuum_enabled = false);

CREATE INDEX finish_message_1_xid_idx
  ON async.finish_message_1(xid);

/* Where the orchestrator had read up to, saved every few seconds (see
 * async.finish_message_maintenance()) so a restart doesn't apply every
 * message in the tables again.  Only a restart
 * reads it; while running, the orchestrator keeps its position in the
 * session (async.finish_cursor), so this isn't written every cycle.
 */
CREATE TABLE async.finish_cursor
(
  snapshot PG_SNAPSHOT
);

CREATE UNIQUE INDEX finish_cursor_one_row
  ON async.finish_cursor((1));

INSERT INTO async.finish_cursor VALUES (NULL);

END;
$bootstrap$;


DO
$code$
BEGIN

BEGIN
  PERFORM 1 FROM async.control LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Async server library incorrectly installed';
  RETURN;
END;

CREATE OR REPLACE FUNCTION async.debug_log() RETURNS BOOL AS
$$
  SELECT debug_log FROM async.control;
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE FUNCTION async.replan() RETURNS TRIGGER AS
$$
BEGIN
  PERFORM async.push_internal_query('DISCARD PLANS');
  RETURN new;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE TRIGGER on_async_control_update 
  AFTER UPDATE ON async.control 
  FOR EACH ROW WHEN (new.debug_log IS DISTINCT FROM old.debug_log)
  EXECUTE PROCEDURE async.replan();

CREATE OR REPLACE FUNCTION async.timer(
  _event TEXT DEFAULT NULL,
  _state INOUT JSONB DEFAULT NULL) RETURNS JSONB AS
$$
  SELECT 
    CASE WHEN NOT (_event IS NOT NULL AND _state IS NULL)
      THEN COALESCE(CASE WHEN _event IS NOT NULL THEN _state END::JSONB, '[]') 
        || jsonb_build_object(
      'event', COALESCE(_event, 'initialized'),
      'happened', clock_timestamp())
    END;
$$ LANGUAGE SQL;

CREATE OR REPLACE FUNCTION async.format_timing(i INTERVAL) RETURNS TEXT AS
$$
  SELECT 
    CASE WHEN e > 9999999
      THEN '*******'
      ELSE lpad(e::TEXT, 7)
    END
  FROM 
  (
    SELECT (extract('epoch' FROM i) * 1000000)::BIGINT e
  );
$$ LANGUAGE SQL IMMUTABLE;


/* The connection string the server uses to reach itself when none is
 * configured: the server's own socket directory (localhost where there is
 * none) and port, as the current user, to the current database.  Over the
 * socket, local trust or peer authentication typically lets a superuser in
 * without a password; anyone else needs a password in a configured
 * self_connection_string (dblink requires one for non-superusers).
 */
CREATE OR REPLACE FUNCTION async.default_self_connection_string()
  RETURNS TEXT AS
$$
  SELECT string_agg(
    format('%s=''%s''', k, replace(replace(v, E'\\', E'\\\\'), '''', E'\\''')),
    ' ' ORDER BY n)
  FROM
  (
    VALUES
      /* the socket only for those who may read where it is (and who
       * could use it without a password): superusers, typically
       */
      (1, 'host', COALESCE(
        CASE
          WHEN pg_has_role('pg_read_all_settings', 'MEMBER')
            OR (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
          THEN NULLIF(trim(split_part(
            current_setting('unix_socket_directories'), ',', 1)), '')
        END,
        'localhost')),
      (2, 'port', current_setting('port')),
      (3, 'user', current_user::TEXT),
      (4, 'dbname', current_database()::TEXT)
  ) p(n, k, v);
$$ LANGUAGE SQL STABLE;

/* How the orchestrator's database reaches itself over dblink: the
 * configured self_connection_string or, when that's NULL, the self target's
 * connection string, which startup creates from the same setting (with
 * async.default_self_connection_string() as the default) and which the
 * server's own tasks already run through.  Never read self_connection_string
 * directly: dblink is strict, so a NULL connection string doesn't fail, it
 * quietly does nothing.
 */
CREATE OR REPLACE FUNCTION async.self_connection_string() RETURNS TEXT AS
$$
  SELECT COALESCE(
    c.self_connection_string,
    (SELECT t.connection_string FROM async.target t
     WHERE t.target = c.self_target),
    async.default_self_connection_string())
  FROM async.control c;
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE FUNCTION async.log(
  _level TEXT,
  _message TEXT) RETURNS VOID AS
$$
DECLARE
  _debug_log BOOL DEFAULT (SELECT async.debug_log());
BEGIN
  IF _level = 'NOTICE'
  THEN 
    RAISE NOTICE '%', _message;
  ELSEIF _level = 'WARNING'
  THEN
    RAISE WARNING '%', _message;
  ELSEIF _level = 'DEBUG'
  THEN
    IF NOT _debug_log
    THEN
      RETURN;
    END IF;
    
    RAISE NOTICE '%', _message;
  ELSE
    PERFORM dblink_exec(
      async.self_connection_string(),
      format(
        'INSERT INTO async.server_log(level, message) VALUES (%s, %s)',
        quote_literal(_level),
        quote_literal(_message)));

    RAISE EXCEPTION '%', _message;
  END IF;

  INSERT INTO async.server_log(level, message) VALUES (_level, _message);
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE FUNCTION async.log(
  _message TEXT) RETURNS VOID AS
$$
BEGIN
  PERFORM async.log('NOTICE', _message);
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION async.log_timer(
  _state JSONB,
  _prefix TEXT) RETURNS TEXT AS
$$
  SELECT 
    async.log(_prefix || 'timing (us) ' || COALESCE(string_agg(
      format(
        '%s: %s', 
        e->>'event', 
        async.format_timing(i)),
      ' ') FILTER (WHERE n > 1), ''))
  FROM
  (
    SELECT 
      *,
      (e->>'happened')::TIMESTAMPTZ 
        - lag((e->>'happened')::TIMESTAMPTZ) OVER (ORDER BY n) i
    FROM jsonb_array_elements(_state) WITH ORDINALITY AS R(e, n)
  )
$$ LANGUAGE SQL;


CREATE OR REPLACE VIEW async.v_target AS 
  SELECT 
    t.*,
    COUNT(task_id) AS active_workers
  FROM async.target t
  LEFT JOIN async.worker USING(target)
  GROUP BY target;


CREATE OR REPLACE VIEW async.v_target_status AS
  SELECT 
    target,
    COUNT(*) AS tasks_entered_24h,
    COUNT(*) FILTER(WHERE entered >= now() - '1 hour'::INTERVAL) 
      AS tasks_entered_1h,
    COUNT(*) FILTER(WHERE entered >= now() - '1 minute'::INTERVAL) 
      AS tasks_entered_1m,    
    COUNT(*) FILTER (WHERE consumed IS NULL AND processed IS NULL) AS tasks_pending,
    COUNT(*) FILTER (WHERE processed IS NULL AND yielded IS NULL) AS tasks_running,
    COUNT(*) FILTER (WHERE processed IS NULL AND yielded IS NOT NULL) AS tasks_yielded,
    COALESCE(cpt.workers, 0) AS concurency_assigned_workers,
    COUNT(*) FILTER (
        WHERE 
          consumed IS NOT NULL 
          AND processed IS NULL
          AND t.concurrency_pool IS DISTINCT FROM t.target) 
      AS concurrency_external_pool,
    COALESCE(cp.max_workers, target.max_concurrency) AS concurency_max_workers
  FROM async.target
  LEFT JOIN async.task t USING(target)
  LEFT JOIN async.concurrency_pool cp ON 
    target.target = cp.concurrency_pool
  LEFT JOIN async.concurrency_pool_tracker cpt ON 
    cp.concurrency_pool = cpt.concurrency_pool
  WHERE entered >= now() - '1 day'::INTERVAL
  GROUP BY target, cp.concurrency_pool, cpt.concurrency_pool
  ORDER BY target;

/* verify all connection strings */
CREATE OR REPLACE FUNCTION async.test_connections() RETURNS VOID AS
$$
DECLARE
  t RECORD;
BEGIN
  /* the server must reach itself (deferral, request latches, logging):
   * without that the orchestrator doesn't start
   */
  PERFORM async.log('DEBUG', 'Testing self connection');
  BEGIN
    IF NOT EXISTS (
      SELECT 1 FROM dblink(async.self_connection_string(), 'SELECT 0')
        AS R(V INT))
    THEN
      RAISE EXCEPTION 'no connection string';
    END IF;
  EXCEPTION WHEN OTHERS THEN
    RAISE EXCEPTION 'Unable to connect to self (self_connection_string, '
      'else target %): %',
      (SELECT self_target FROM async.control), SQLERRM;
  END;

  FOR t IN SELECT * FROM async.target
  LOOP
    BEGIN
      PERFORM async.log('DEBUG', 'Testing target ' || t.target);
      PERFORM * FROM dblink(
        (SELECT t.connection_string),
        'SELECT 0') AS R(V INT);
    EXCEPTION WHEN OTHERS THEN
      PERFORM async.log('WARNING', 'Unable to connect to ' || t.target);
    END;
  END LOOP;

END;
$$ LANGUAGE PLPGSQL;


/* set up the table that manages tracking of threads in flight. Also set
 * up the concurrency pool tracker.   There is no requirement for pools to be
 * explicitly configured, but if they are, they can be set up here.
 */
CREATE OR REPLACE FUNCTION async.initialize_workers(
  g async.control,
  _startup BOOL DEFAULT false) RETURNS VOID AS
$$
BEGIN
  /* leaving open for hot worker recalibration */
  IF _startup
  THEN
    PERFORM async.log('Force disconnecting existing workers');
    PERFORM async.disconnect(n, 'worker initialize')
    FROM 
    (
      SELECT unnest(dblink_get_connections()) n
    ) q
    WHERE n LIKE 'async.worker%';

    DELETE FROM async.worker;
  END IF;

  PERFORM async.log('Initializing concurrency pools');
  DELETE FROM async.concurrency_pool_tracker;

  PERFORM async.set_concurrency_pool_tracker(array_agg(concurrency_pool))
  FROM async.task_running t
  WHERE 
    async.task_execution_state(t) = 'READY';

  INSERT INTO async.worker SELECT 
    s,
    'async.worker_' || s
  FROM generate_series(1, g.workers) s;

  PERFORM async.log('Worker initialization complete');
END;
$$ LANGUAGE PLPGSQL;


/* reconfigure worker count on the fly. Will only adjust down if the 
 * until hitting a busy slot.
 */
CREATE OR REPLACE FUNCTION async.reinitialize_workers() RETURNS VOID AS
$$
DECLARE
  _live_worker_count INT;
  _configured_worker_count INT;
  _active_connections TEXT[];
  w RECORD;
  _min_free_slot INT;
BEGIN
  SELECT INTO _live_worker_count count(*) FROM async.worker;
  SELECT INTO _configured_worker_count workers FROM async.control;

  IF _configured_worker_count = _live_worker_count
  THEN
    RETURN;
  END IF;

  IF _configured_worker_count > _live_worker_count
  THEN
    PERFORM async.log(
      format('Expanding worker count from %s to %s workers',
      _live_worker_count, 
      _configured_worker_count));

    INSERT INTO async.worker SELECT 
      s,
      'async.worker_' || s
    FROM generate_series(_live_worker_count + 1, _configured_worker_count) s;
  ELSE
    SELECT INTO _min_free_slot min(slot)
    FROM async.worker w1
    WHERE 
      slot > _configured_worker_count
      AND NOT EXISTS (
        SELECT 1 FROM async.worker w2
        WHERE 
          w2.slot >= w1.slot
          AND w2.slot > _configured_worker_count
          AND w2.task_id IS NOT NULL
      );

    IF _min_free_slot IS NULL
    THEN
      PERFORM async.log('Unable to free any workers due to being active');
      RETURN;
    END IF;

    IF _min_free_slot > _configured_worker_count + 1
    THEN
      PERFORM async.log(
        format(
          'Reducing to %s workers, accounting for tasks in progress',
          _min_free_slot));
    ELSE
      PERFORM async.log(
        format(
          'Reducing worker count from %s to %s workers',
          _live_worker_count, 
          _configured_worker_count));    
    END IF;

    _active_connections := dblink_get_connections();

    FOR w IN 
      SELECT *, name = ANY(_active_connections) AS active 
      FROM async.worker w
      WHERE slot >= _min_free_slot
    LOOP
      IF w.active 
      THEN
        PERFORM async.disconnect(name, 'worker shutdown');
      END IF;

      DELETE FROM async.worker WHERE slot = w.slot;
    END LOOP;
  END IF;
END;
$$ LANGUAGE PLPGSQL;



CREATE OR REPLACE FUNCTION async.active_workers() RETURNS BIGINT AS
$$
  SELECT count(*) 
  FROM async.worker
  WHERE task_id IS NOT NULL;
$$ LANGUAGE SQL STABLE;

/* experimential version of task lookup moved to function in order to install
 * planner directives.
 */
CREATE OR REPLACE FUNCTION async.candidate_tasks(
  _concurrency_pool TEXT,
  _limit INT) RETURNS SETOF async.task AS
$$
DECLARE 
  pt RECORD;
  tt TIMESTAMPTZ;
  q TEXT;
BEGIN
  SET LOCAL enable_bitmapscan TO false;  

  RETURN QUERY SELECT * FROM async.task_running t
  WHERE
    _concurrency_pool = t.concurrency_pool
    AND async.task_execution_state(t) = 'READY'
    AND (eligible_when IS NULL OR eligible_when <= now())
    /* only tasks committed before this cycle: see async.v_candidate_task */
    AND entered < now()
  ORDER BY priority, entered
  LIMIT _limit;

  SET LOCAL enable_bitmapscan TO true;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE VIEW async.v_candidate_task_experimental AS 
  SELECT * FROM
  (
    SELECT 
      t.*,
      tg.connection_string,
      tg.default_timeout,
      pt.max_workers,
      pt.workers,
      0::BIGINT AS n
    FROM async.concurrency_pool_tracker pt
    CROSS JOIN async.control
    CROSS JOIN LATERAL 
    (
      SELECT * FROM async.candidate_tasks(
        pt.concurrency_pool, 
        pt.max_workers - pt.workers)
    ) t
    JOIN async.target tg USING(target)
    WHERE 
      pt.workers < pt.max_workers 
      AND t.target != self_target
      AND pt.concurrency_pool != self_target
  ) 
  ORDER BY priority, entered
  LIMIT (SELECT g.workers - async.active_workers() FROM async.control g);


CREATE OR REPLACE VIEW async.v_candidate_task AS 
  SELECT * FROM
  (
    SELECT 
      t.*,
      tg.connection_string,
      tg.default_timeout,
      pt.max_workers,
      pt.workers,
      0::BIGINT AS n
    FROM async.concurrency_pool_tracker pt
    CROSS JOIN async.control
    CROSS JOIN LATERAL (
      SELECT * FROM async.task_running t
      WHERE
        pt.concurrency_pool = t.concurrency_pool
        AND async.task_execution_state(t) = 'READY'
        AND (eligible_when IS NULL OR eligible_when <= now())
        /* Only tasks entered before this cycle's transaction began.  A
         * task pushed in this cycle (a flow node, pushed when its parent
         * finished) isn't committed until the cycle ends.  Started now, a
         * task that calls back at once (a flow node pushing its steps
         * through flow.push_steps) couldn't see its own row, and the push
         * was refused as if the node weren't running.  entered defaults to
         * clock_timestamp(), so a row inserted in this transaction has
         * entered >= now(); such tasks start next cycle, once committed.
         */
        AND entered < now()
      ORDER BY priority, entered
      LIMIT pt.max_workers - pt.workers
    ) t 
    JOIN async.target tg USING(target)
    WHERE 
      pt.workers < pt.max_workers 
      AND t.target != self_target
      AND pt.concurrency_pool != self_target
  ) 
  ORDER BY priority, entered
  LIMIT (SELECT g.workers - async.active_workers() FROM async.control g);

/* experimental version to assigning tasks to optimal slot all at once instead
 * of iterative loop.
 */
CREATE OR REPLACE VIEW async.v_task_assigned_worker AS 
  WITH tasks_to_run AS MATERIALIZED
  (
    SELECT 
      t.*,
      row_number() OVER (PARTITION BY target) idx 
    FROM async.v_candidate_task t
  ),
  avail_workers AS
  (
    SELECT 
      w2.*,
      row_number() OVER (PARTITION BY target) idx
    FROM async.worker w2
    WHERE w2.task_id IS NULL
  ),
  matched_target AS
  (
    SELECT 
      t.*,
      NULL::INT AS idx2,
      aw.slot,
      aw.name,
      'keep'::TEXT AS connect_action
    FROM tasks_to_run t
    JOIN avail_workers aw USING(target, idx)
    WHERE query IS NOT NULL
  ),
  remain_workers AS
  (
    SELECT 
      w2.*,
      row_number() OVER (ORDER BY w2.target NULLS FIRST) idx2
    FROM async.worker w2
    LEFT JOIN matched_target mt USING(slot)
    WHERE 
      mt.target IS NULL
      AND w2.task_id IS NULL
  ),
  remain_tasks AS
  (
    SELECT 
      t.*,
      row_number() OVER () idx2
    FROM tasks_to_run t
    LEFT JOIN matched_target mt USING(task_id)
    LEFT JOIN remain_workers rw USING (idx2)
    WHERE 
      mt.task_id IS NULL
      AND t.query IS NOT NULL  
  )
  SELECT mt.* 
  FROM matched_target mt
  UNION ALL SELECT 
    rt.*,
    rw.slot,
    rw.name,
    CASE WHEN 
      rw.target IS NULL THEN 'connect'::TEXT 
      ELSE 'reconnect' 
    END AS connect_action      
  FROM remain_tasks rt
  JOIN remain_workers rw USING(idx2)
  UNION ALL SELECT 
    t.*,
    NULL::INT,
    NULL::INT,
    NULL::TEXT,
    'non query'::TEXT AS connect_action
  FROM tasks_to_run t
  WHERE query IS NULL;




CREATE OR REPLACE FUNCTION async.disconnect(
  _name TEXT,
  _reason TEXT) RETURNS VOID AS
$$
BEGIN
  PERFORM async.log(format('Disconnecting worker %s via %s', _name, _reason));
  
  BEGIN
    PERFORM dblink_disconnect(_name);
  EXCEPTION WHEN OTHERS THEN 
    PERFORM async.log(
      'WARNING', 
      format('Got %s during connection disconnect', SQLERRM));
  END;

  UPDATE async.worker w SET 
    target = NULL,
    task_id = NULL,
    running_since = NULL
  WHERE w.name = _name;
END;
$$ LANGUAGE PLPGSQL;


/* dblink obnoxiously requires the result structure to be specified when the
 * result is pulled from the asynchronous query.  Since we don't know what the
 * query is is doing, or what it is returning, it is wrapped in a DO block in 
 * order to coerce the result stucture. 'EXECUTE' does not require result 
 * specfication so we use it to actually drive the query, (introducing some 
 * overhead for very large queries, but that's not a good fit for this library).
 *
 * Stored procedure invocations (CALL) are a specific and limited exception to 
 * that; only top level procedures can manage transaction state so wrapping them
 * does nothing helpful.  It's tempting to have a function that receives the 
 * query and executes it on the receiving side of the asynchronous call, 
 * something like async.receive_query(), but this presumes the asynchronous
 * library is loaded on the target which is for now not a requirement.
 */
CREATE OR REPLACE FUNCTION async.wrap_query(
  _query TEXT, 
  _task_id BIGINT) RETURNS TEXT AS
$$
  SELECT 
    CASE WHEN left(trim(_query), 4) ILIKE 'CALL'
      OR left(trim(_query), 6) ILIKE 'VACUUM'
      THEN _query
      ELSE
        format($abc$
DO
$def$
BEGIN
  /* executing asynchronous query from async for task_id %s */
  EXECUTE %s;
END;
$def$ 
$abc$,
        _task_id,
        quote_literal(_query))
      END;
$$ LANGUAGE SQL IMMUTABLE;  




CREATE OR REPLACE FUNCTION async.set_concurrency_pool_tracker(
  _pools TEXT[]) RETURNS VOID AS
$$
DECLARE
  c RECORD;
BEGIN
  SELECT INTO c * FROM async.control;

  INSERT INTO async.concurrency_pool_tracker(
    concurrency_pool,
    workers,
    max_workers)
  SELECT
    q.concurrency_pool,
    0,
    COALESCE(cp.max_workers, c.default_concurrency_pool_workers)
  FROM
  (
    SELECT unnest(_pools) AS concurrency_pool
  ) q
  LEFT JOIN async.concurrency_pool cp USING(concurrency_pool)
  /* only pools without a row yet.  For a row that exists, the unique check
   * of the insert waits for any open transaction updating it, and the
   * orchestrator updates these rows in every cycle that finishes tasks.  A
   * task that pushes more tasks would then wait for the orchestrator while
   * the orchestrator, recording the tasks it has just started, waits for
   * the task's own row: a deadlock.  Reading the row doesn't wait.
   */
  WHERE NOT EXISTS (
    SELECT 1 FROM async.concurrency_pool_tracker t
    WHERE t.concurrency_pool = q.concurrency_pool)
  ON CONFLICT DO NOTHING;
END;
$$ LANGUAGE PLPGSQL;


/* Sets how many workers a concurrency pool may use, now, until the
 * orchestrator restarts: to give a pool more room for a while, hold one
 * back, or test.  NULL goes back to the configured limit, which is also how
 * to apply a changed configuration without a restart.  Lowering the limit
 * doesn't stop running tasks; new ones start once the pool is below it.
 * Returns the limit now in force.
 */
CREATE OR REPLACE FUNCTION async.set_pool_limit(
  _concurrency_pool TEXT,
  _max_workers INT) RETURNS INT AS
$$
DECLARE
  _limit INT;
BEGIN
  IF _max_workers < 0
  THEN
    RAISE EXCEPTION 'a pool limit can''t be negative (got %)', _max_workers;
  END IF;

  /* a pool with no task yet has no tracker row: create it */
  PERFORM async.set_concurrency_pool_tracker(array[_concurrency_pool]);

  UPDATE async.concurrency_pool_tracker p SET
    max_workers = COALESCE(
      _max_workers,
      (
        SELECT cp.max_workers
        FROM async.concurrency_pool cp
        WHERE cp.concurrency_pool = p.concurrency_pool
      ),
      (SELECT default_concurrency_pool_workers FROM async.control))
  WHERE p.concurrency_pool = _concurrency_pool
  RETURNING max_workers INTO _limit;

  PERFORM async.log(format(
    'concurrency pool %s: limit set to %s%s',
    _concurrency_pool,
    _limit,
    CASE WHEN _max_workers IS NULL THEN ' (configured)' ELSE ' until restart' END));

  RETURN _limit;
END;
$$ LANGUAGE PLPGSQL;


/* optimized version to consolidate queries reading and writing */
CREATE OR REPLACE FUNCTION async.run_tasks(
  timer INOUT JSONB DEFAULT NULL, 
  did_stuff OUT BOOL) RETURNS RECORD AS
$$
DECLARE
  r RECORD;
  c async.control;
  _max_retry_count INT DEFAULT 5;
  _retry_counter INT DEFAULT 1;

  /* an array of jsonb, not a jsonb array: PL/pgSQL appends to an array in
   * place, where each jsonb || copies everything appended so far (quadratic
   * in the tasks started per cycle) */
  _tasks_ran JSONB[] DEFAULT '{}';
  _test_connection BOOL DEFAULT false;

  _first BOOL DEFAULT true;
BEGIN 
  did_stuff := false;

  SELECT INTO c * FROM async.control;

  FOR r IN SELECT * FROM async.v_task_assigned_worker
  LOOP
    IF _first 
    THEN
      timer := async.timer('asn', timer);
      _first := false;
    END IF;

    BEGIN
      PERFORM async.log(
        'DEBUG',
        format(
          'Running task id %s pool %s slot: %s %s %s[action %s]', 
          r.task_id, 
          r.concurrency_pool,
          r.slot,
          COALESCE('data: "' || r.task_data::TEXT || '" ', ''),
          CASE WHEN r.source IS NOT NULL
            THEN format('via %s ',  r.source)
            ELSE ''
          END,
          r.connect_action));

      IF r.connect_action = 'keep' AND _test_connection
      THEN
        BEGIN
          PERFORM * FROM dblink(r.name, 'SELECT 0') AS R(v INT);
        EXCEPTION WHEN OTHERS THEN
          PERFORM async.log(
            'WARNING',
            format(
              'When testing connection for task: %s in slot: %s '
              'for connection: %s, got %s', 
              r.task_id,
              r.slot,
              r.name,
              SQLERRM));

            r.connect_action := 'reconnect';
        END;
      END IF;

      IF r.connect_action = 'reconnect'
      THEN
        PERFORM async.disconnect(r.name, 'reconnect');
        r.connect_action = 'connect';
      END IF;

      IF r.connect_action = 'connect'
      THEN
        LOOP
          /* give it the old college try...if connection fields repeat a few 
           * times before giving up.
           * XXX: Maybe better to yield the task 
           * back with some future execution time.
           */
          BEGIN 
            PERFORM dblink_connect(r.name, r.connection_string);

            EXIT;
          EXCEPTION WHEN OTHERS THEN
            IF SQLERRM = 'could not establish connetction' 
              AND _retry_counter < _max_retry_count
            THEN
              PERFORM async.log(
                'WARNING',
                format(
                  'Retrying failed connection when runnning task %s '
                  '(attempt %s of %s)', 
                  r.task_id,
                  _retry_counter,
                  _max_retry_count));            

              _retry_counter := _retry_counter + 1;
            ELSE 
              RAISE;
            END IF;
          END;
        END LOOP;
      END IF;

      IF r.connect_action = 'non query'
      THEN
        UPDATE async.task_running SET consumed = clock_timestamp() 
        WHERE task_id = r.task_id;        
      ELSE
        /* because the task id is not available to the task creators, inject it
         * via special macro.
         */
        PERFORM dblink_send_query(r.name, async.wrap_query(
          replace(r.query, '##flow.TASK_ID##', r.task_id::TEXT), r.task_id));
      END IF;

      _tasks_ran := _tasks_ran || jsonb_build_object(
        'task_id', r.task_id,
        'target', r.target,
        'slot', r.slot,
        'pool', r.concurrency_pool,
        'timeout', r.default_timeout);

      PERFORM nextval('task_counter');

    EXCEPTION WHEN OTHERS THEN
      PERFORM async.log(
        'WARNING',
        format(
          'Got %s when attempting to run task %s in slot %s', 
          SQLERRM, 
          r.task_id,
          r.slot));

      UPDATE async.task SET 
        consumed = clock_timestamp(),
        processed = clock_timestamp(),
        failed = true,
        finish_status = 'FAILED',
        processing_error = SQLERRM
      WHERE task_id = r.task_id;

      PERFORM async.disconnect(r.name, 'run task failure');
    END;

    did_stuff := true;
  END LOOP;

  IF _first 
  THEN
    timer := async.timer('asn', timer);
  END IF;

  timer := async.timer('alr',timer);

  IF did_stuff
  THEN
    WITH tasks_ran AS
    (
      SELECT
        (j->>'task_id')::BIGINT AS task_id,
        j->>'target' AS target,
        (j->>'slot')::INT AS slot,
        j->>'pool' AS concurrency_pool,
        (j->>'timeout')::INTERVAL AS default_timeout,
        timing
      FROM unnest(_tasks_ran) j
      CROSS JOIN (SELECT clock_timestamp() AS timing) 
    ),
    upd_worker AS
    (
      UPDATE async.worker aw SET
        task_id = tr.task_id,
        target = tr.target,
        running_since = timing
      FROM tasks_ran tr
      WHERE tr.slot = aw.slot
    ),
    upd_task AS
    (
      UPDATE async.task_running t SET 
        consumed = timing,
        times_up = timing + COALESCE(
          manual_timeout, 
          default_timeout, 
          c.default_timeout),
        tracked = true
      FROM tasks_ran tr
      WHERE tr.task_id = t.task_id
    )
    UPDATE async.concurrency_pool_tracker cpt
    SET workers = workers + count
    FROM
    (
      SELECT
        concurrency_pool,
        COUNT(*)
      FROM tasks_ran 
      GROUP BY 1
    ) q
    WHERE cpt.concurrency_pool = q.concurrency_pool;         
  END IF;

  timer := async.timer('trk', timer);
END; 
$$ LANGUAGE PLPGSQL;


/* claim up to _limit dispatched (RUNNING) tasks without a routine, once;
 * see async.get_tasks() / async.get_tasks_wait() in async.sql.  Never waits:
 * a sleeping statement would hold its snapshot (see there).
 */
CREATE OR REPLACE FUNCTION async.get_tasks_internal(
  _target TEXT,
  _limit INT DEFAULT 1,
  task_id OUT BIGINT,
  priority OUT INT,
  times_up OUT TIMESTAMPTZ,
  task_data OUT JSONB) RETURNS SETOF RECORD AS
$$
DECLARE
  _task_ids BIGINT[];
  _processed_task_ids BIGINT[];
  _now TIMESTAMPTZ;
  _retries INT := 0;
BEGIN 
  /* Claim tasks.  On a normal target another consumer's fetch sets
   * processed, which moves the row from task_running to task_complete; a
   * concurrent SKIP LOCKED scan that reaches the old row version then fails
   * with "tuple to be locked was already moved to another partition"
   * (serialization_failure) instead of skipping it.  Nothing has been
   * changed at that point, so simply claim again: the next statement's
   * snapshot no longer sees the moved row.
   */
  LOOP
    BEGIN
      WITH data AS MATERIALIZED
      (
        SELECT r.task_id, r.asynchronous_finish
        FROM async.task_running r
        WHERE
          r.query IS NULL
          AND r.concurrency_pool = _target
          AND async.task_execution_state(r) = 'RUNNING'
        ORDER BY r.priority, r.entered 
        FOR UPDATE SKIP LOCKED
        LIMIT _limit
      )
      SELECT INTO 
        _task_ids,
        _processed_task_ids
        array_agg(d.task_id),
        array_agg(d.task_id) FILTER (WHERE d.asynchronous_finish IS NOT TRUE)
      FROM data d;

      EXIT;
    EXCEPTION WHEN serialization_failure THEN
      _retries := _retries + 1;

      IF _retries >= 100
      THEN
        RAISE;
      END IF;
    END;
  END LOOP;

  IF array_upper(_task_ids, 1) >= 1 
  THEN
    /* the time of the fetch, not the caller's transaction start (now()) */
    _now := clock_timestamp();

    RETURN QUERY WITH data AS
    (
      UPDATE async.task t SET
        processed = CASE WHEN asynchronous_finish IS NOT TRUE then _now END,
        yielded = CASE WHEN asynchronous_finish IS TRUE then _now END
      WHERE t.task_id = ANY(_task_ids)
      RETURNING *
    )
    SELECT
      d.task_id,
      d.priority,
      d.times_up,
      d.task_data
    FROM data d;

    /* it's tempting to update concurrency tracker here, but it's safer to 
     * pass that to the main thread as an internal query.  Only tasks
     * finished by the fetch release their slot here; yielded tasks
     * (asynchronous finish targets) keep it until async.finish(), which
     * releases it through finish_internal().
     *
     * XXX: yield_upon_finish / track yielded not supported
     * XXX: target / concurrency pool assumed to be the same.
     */
    IF array_upper(_processed_task_ids, 1) >= 1
    THEN
      PERFORM async.push_internal_query(format(
        'UPDATE async.concurrency_pool_tracker SET '
        'workers = workers - %s WHERE concurrency_pool = %s',
        array_upper(_processed_task_ids, 1),
        quote_literal(_target)));
    END IF;
  END IF;
END;
$$ LANGUAGE PLPGSQL;



CREATE OR REPLACE FUNCTION async.check_task_ids(
  _task_ids BIGINT[],
  _context TEXT) RETURNS BIGINT[] AS
$$
DECLARE
  _missing_task_ids BIGINT[];
  _duplicate_task_ids BIGINT[];
  _eligible_task_ids BIGINT[];
BEGIN
  SELECT INTO _missing_task_ids, _duplicate_task_ids, _eligible_task_ids
    array_agg(t.task_id) FILTER(WHERE t2.task_id IS NULL),
    array_agg(t.task_id) FILTER(
      WHERE t2.task_id IS NOT NULL AND processed IS NOT NULL),
    array_agg(t.task_id) FILTER(
      WHERE t2.task_id IS NOT NULL AND processed IS NULL)    
  FROM 
  (
    SELECT unnest(_task_ids) task_id
  ) t
  LEFT JOIN async.task t2 ON
    t.task_id = t2.task_id;

  IF array_upper(_missing_task_ids, 1) > 0
  THEN
    PERFORM async.log(
      'WARNING',
      format(
        'Attempted action on bad task_ids %s for %s', 
        _missing_task_ids,
        _context));
  END IF;

  IF array_upper(_duplicate_task_ids, 1) > 0
  THEN
    PERFORM async.log(
      'WARNING',
      format(
        'Attempted action on already finished task_ids %s for %s', 
        _duplicate_task_ids,
        _context));
  END IF;

  RETURN _eligible_task_ids;

END;
$$ LANGUAGE PLPGSQL;
  


/* certain routines should only be called from within the orchestrator itself,
 * so check for that.
 */
CREATE OR REPLACE FUNCTION async.check_orchestrator(
  _context TEXT) RETURNS VOID AS
$$
DECLARE 
  _pid INT DEFAULT pg_backend_pid();
  _orchestrator_pid INT DEFAULT (SELECT pid FROM async.control);
BEGIN
  IF _pid IS DISTINCT FROM _orchestrator_pid
  THEN
    PERFORM async.log(
      'ERROR',
      format(
        'pid %s attempted illegal action %s reserved to orchestrator pid %s',
        _pid, 
        _context,
        _orchestrator_pid));
  END IF;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE VIEW async.v_finish_task AS
  SELECT 
    w.slot, 
    w.name, 
    t.task_id, 
    t.asynchronous_finish,
    t.processed IS NOT NULL AS already_finished,
    t.finish_status = 'CANCELED' AS canceled,
    d.name IS NOT NULL AS has_connection
  FROM async.task_running t
  LEFT JOIN async.worker w USING(task_id)
  LEFT JOIN
  (
    SELECT unnest(dblink_get_connections()) name
  ) d USING(name);

/* 
 * Sets complete and release worker with attached connection (if any).  If
 * the connection is active, the query will be cancelled and additionally 
 * disconnected.  Various adjustments to the task table are then made depending
 * on reason why the task is to be completed as given by status.
 *
 * Some task completions are not actually completions, for example, tasks can be
 * yielded pending some external action, or paused (which will express as a 
 * cancel but allow the task to be picked up again).
 *
 * This function may only be run from the asnyc main server itself.async.finish_internal
 */
CREATE OR REPLACE FUNCTION async.finish_internal(
  _task_ids BIGINT[],
  _status async.finish_status_t,
  _context TEXT,
  _error_message TEXT,
  _duration INTERVAL,
  _timer INOUT JSONB DEFAULT NULL) RETURNS JSONB AS
$$
DECLARE
  _finish_time TIMESTAMPTZ DEFAULT clock_timestamp();
  r RECORD;
  _disconnect BOOL;
  _task_id_keep_connections BIGINT[];
  _level TEXT;
  _reap_error_message TEXT;
  _failed BOOL;
  _reaping BOOL;
  _first BOOL DEFAULT TRUE;

  /* jsonb[], not a jsonb array, for linear appends (see run_tasks()) */
  _reaping_status JSONB[] DEFAULT '{}';
BEGIN 
  /* only the orchestration process is allowed to finish tasks */
  PERFORM async.check_orchestrator('finish()');

  /* if coming in from the reaper (connections finishing), status is determined
   * from the query result.
   */
  _reaping := _status IS NULL;

  /* log tasks that are fininshed in bulk with explicit status */
  PERFORM async.log(
    'DEBUG',
    format(
      'Finishing task ids {%s} via %s with status, "%s"%s',   
      array_to_string(_task_ids, ', '),
      _context,
      _status,
      COALESCE(' via: ' || _error_message, '')))
  WHERE NOT _reaping;

  /* Cancel queries and disconnect as appropriate.  Any "non-success" result
   * will additionally always disconnect as a precaution.  Properly executed 
   * tasks may keep connection open as an optmiization.  Processing connections 
   * in a loop is painful, but the list should normally be small and the error 
   * trapping has to be precise.
   *
   * Note, reap_tasks checks query 'is_busy', but there are other paths into 
   * this code (for example cancelling) so we double check.
   */
  FOR r IN SELECT * FROM async.v_finish_task WHERE task_id = ANY(_task_ids)
  LOOP
    IF _first = true
    THEN  
      _timer := async.timer('fit', _timer);
      _first := false;
    END IF;
    IF r.already_finished
    THEN
      PERFORM async.log(
        'WARNING',
        format(
          'Attempting to finish already finished task ids {%s} via %s with status, "%s"%s',   
          r.task_id,
          _context,
          COALESCE(_status::TEXT, '(reaping)'),
          COALESCE(' via: ' || _error_message, '')))
      WHERE NOT r.canceled;

      CONTINUE;
    END IF;

    /* retest worker just in case something else cancelled task from earlier
     * in the loop (say, a cascaded trigger).  Verify via double checking 
     * the task_id in the worker.
     */
    CONTINUE WHEN (SELECT task_id FROM async.worker WHERE slot = r.slot)
      IS DISTINCT FROM r.task_id;

    /* It's time to clear the dblink result state if reaping connections.
     *
     * The dblink API requires two get result calls for async, one to get the 
     * result, one to reset the connection to read-ready state.  errors are 
     * trapped there, but there are edge scenarios where an exception is 
     * thrown from a disconnect, so they are trapped and the task is presumed
     * failed.
     */
    IF r.has_connection AND _status IS DISTINCT FROM 'CANCELED'
    THEN
      BEGIN
        SET LOCAL client_min_messages = 'WARNING';
        PERFORM * FROM dblink_get_result(r.name, false) AS R(v TEXT);
        _reap_error_message := dblink_error_message(r.name);
        PERFORM * FROM dblink_get_result(r.name) AS R(v TEXT);
        SET LOCAL client_min_messages = default;
      EXCEPTION WHEN OTHERS THEN
        _reap_error_message := SQLERRM;
      END;
    END IF;

    _error_message := COALESCE(_error_message, _reap_error_message);      

    /* reap tasks leaves responsibility of status to finish. */
    IF _reaping
    THEN
      _failed := _reap_error_message IS DISTINCT FROM 'OK';

      IF NOT _failed
      THEN
        _error_message := NULL;
      END IF;

      _status := CASE 
        WHEN _failed THEN 'FAILED'
        WHEN r.asynchronous_finish THEN 'YIELDED'
        ELSE 'FINISHED'
      END::async.finish_status_t;

      _reaping_status := _reaping_status || jsonb_build_object(
        'task_id', r.task_id,
        'status', _status,
        'error_message', _error_message);

      PERFORM async.log(
        'DEBUG',
        format(
          'Finishing task ids {%s} via %s with status, "%s"%s',   
          array_to_string(array[r.task_id], ', '),
          _context,
          _status,
          COALESCE(' via: ' || _error_message, '')));
    END IF;

    /* assume we don't have to disconnect if the executed task returns 
     * normally.
     */
    _disconnect := _status NOT IN('FINISHED', 'YIELDED', 'DEFERRED', 'FAILED');

    /* dblink can raise spurious erorrs during various network induced edge 
     * cases...if so capture them and blend message into the task error.  
     * Precise error trapping is important so that edge case errors can be 
     * recorded to the task table.
     */
    BEGIN
      IF dblink_is_busy(r.name) = 1
      THEN
        _disconnect := true;
        PERFORM dblink_cancel_query(r.name);
      END IF;
    EXCEPTION WHEN OTHERS THEN
      _disconnect := true;
      _error_message := 
        COALESCE(_error_message || '. also, ', '') 
        || format('Got unexpected error %s while canceling %s',
          SQLERRM, r.name); 
    END;

    /* Also be nervous about thrown errors from disconnect.
     * XXX: TODO: preserve connection in some scenarios 
     */
    IF _disconnect
    THEN
      PERFORM async.disconnect(r.name, 'failure during finish task');
    ELSE
      _task_id_keep_connections := _task_id_keep_connections || r.task_id;
    END IF;
  END LOOP;

  _timer := async.timer('fi2', _timer);

  /* clear worker.  if connection is kept, target will be left alone */
  UPDATE async.worker SET 
    task_id = NULL,
    running_since = NULL
  WHERE task_id = ANY(_task_ids);   

  _timer := async.timer('fi3', _timer);

  /* mark task complete, and manage the concurrency pool count, in one
   * statement.
   *
   * A task holding a pool slot (tracked) releases it when it finishes; when
   * it yields, unless it keeps its slot while yielded (track_yielded); and
   * when it goes back in the queue (deferred, paused), taking a new slot
   * when it runs again.  Tasks that release their slot without finishing
   * stay in task_running and are untracked here.
   *
   * Whether a task held a slot is its tracked flag before this update.
   * RETURNING gives the new row, so it's read in the same statement from
   * task_running (o), which sees the row as it was; only the orchestrator
   * changes tracked, so the read needs no lock.  Once PostgreSQL 18 is the
   * minimum, RETURNING old.tracked replaces o.
   */
  WITH data AS
  (
    UPDATE async.task t SET
      processed = CASE
        WHEN
          q.status NOT IN ('YIELDED', 'PAUSED', 'DEFERRED')
          AND NOT (q.status = 'FINISHED' AND yield_upon_finish IS TRUE) THEN _finish_time
      END,
      yielded = CASE
        WHEN q.status = 'YIELDED' OR (q.status = 'FINISHED' AND yield_upon_finish)
        THEN _finish_time
      END,
      failed = q.status IN ('FAILED', 'CANCELED', 'TIMED_OUT'),
      processing_error = NULLIF(error_message, 'OK'),
      /* pause state is special; move task back into unprocessed state */
      consumed = CASE WHEN q.status NOT IN('PAUSED', 'DEFERRED') THEN consumed END,
      finish_status = CASE WHEN
        q.status = 'PAUSED' OR (q.status = 'FINISHED' AND yield_upon_finish)
        THEN NULL ELSE q.status END,
      eligible_when = CASE WHEN q.status = 'DEFERRED' THEN now() + _duration END,
      /* untracked when it releases its slot but stays in task_running: back
       * in the queue, or yielding without keeping its slot.  (SET reads the
       * old row: yield_upon_finish is cleared below.)
       */
      tracked = CASE
        WHEN q.status IN ('PAUSED', 'DEFERRED')
          OR (
            (q.status = 'YIELDED' OR (q.status = 'FINISHED' AND yield_upon_finish))
            AND NOT COALESCE(track_yielded, false))
        THEN false
        ELSE tracked
      END,
      yield_upon_finish = NULL
    FROM
    (
      SELECT
        task_id,
        o.tracked AS was_tracked,
        COALESCE(reap.status, _status) AS status,
        COALESCE(reap.error_message, _error_message) AS error_message
      FROM unnest(_task_ids) task_id
      JOIN async.task_running o USING (task_id)
      LEFT JOIN
      (
        SELECT
          (j->>'task_id')::BIGINT AS task_id,
          (j->>'status')::async.finish_status_t AS status,
          (j->>'error_message') AS error_message
        FROM unnest(_reaping_status) j
      ) reap USING(task_id)
    ) q
    WHERE
      t.task_id = q.task_id
      AND processed IS NULL
    RETURNING t.*, q.was_tracked
  )
  /* finished, yielded without keeping the slot, or back in the queue: the
   * slot is released.  A paused task once kept it and stayed tracked, so
   * each rerun took another, and after an orchestrator restart (which
   * counts from zero) finishing it released one that was never counted:
   * the pool went negative.
   */
  UPDATE async.concurrency_pool_tracker p SET
    workers = workers - newly_finished
  FROM
  (
    SELECT
      concurrency_pool,
      count(*) AS newly_finished
    FROM data
    WHERE
      was_tracked
      AND (
        processed IS NOT NULL
        OR (
          yielded IS NOT NULL
          AND NOT COALESCE(track_yielded, false)
        )
        OR consumed IS NULL  /* deferred or paused */
      )
    GROUP BY 1
  ) q
  WHERE p.concurrency_pool = q.concurrency_pool;

  _timer := async.timer('fi4', _timer);

END;
$$ LANGUAGE PLPGSQL;


/* Which tasks are done? Will only work from the server process hosting the
 * connections.
 */
CREATE OR REPLACE VIEW async.v_ready_to_reap AS
  SELECT t.task_id
  FROM async.worker w 
  LEFT JOIN async.task_running t USING(task_id)
  WHERE 
    w.task_id IS NOT NULL
    AND name = any(dblink_get_connections())
    AND dblink_is_busy(w.name) != 1;




/* Update task to completion state based on query resolving in background. */
CREATE OR REPLACE FUNCTION async.reap_tasks(
  timer INOUT JSONB DEFAULT NULL,
  did_stuff OUT BOOL) RETURNS RECORD AS 
$$
DECLARE
  r RECORD;
  _error_message TEXT;
  _failed BOOL;
  _task_ids BIGINT[];
BEGIN
  SELECT INTO _task_ids array_agg(task_id) 
  FROM async.task_running t
  WHERE 
    async.task_execution_state(t) IN('RUNNING', 'YIELDED', 'READY')
    AND times_up < now();

  timer := async.timer('tmo', timer);

  /* TIMED_OUT (not CANCELED): flow's task completion trigger processes
   * TIMED_OUT like a failure, so dependents (e.g. continue_on_failure cleanup)
   * still run.  CANCELED is reserved for deliberate cancellation.
   */
  PERFORM async.finish_internal(
    _task_ids,
    'TIMED_OUT'::async.finish_status_t,
    'time out tasks',
    'Canceling due to time out',
    NULL::INTERVAL)
  WHERE array_upper(_task_ids, 1) >= 1;

  timer := async.timer('cnl', timer);

  SELECT INTO _task_ids array_agg(task_id) 
  FROM async.v_ready_to_reap;

  /* A task whose query just completed may have asked to be finished in a
   * specific way from inside that query (e.g. async.defer() / flow.defer()
   * on itself).  That request is a finish message written in the task's own
   * transaction, so it only became visible when the query completed,
   * possibly after run_internal() looked earlier in this cycle.  Reaping such
   * a task as it is would finish it as FINISHED and lose the request (e.g.
   * DEFERRED).  So apply the finish messages now: run_finish_messages()
   * takes its snapshot after dblink_is_busy() saw the queries complete, i.e.
   * after their commits.  Applying a request releases the task's worker, so
   * only the tasks still on a worker are reaped.
   */
  IF array_upper(_task_ids, 1) >= 1
  THEN
    SELECT INTO timer * FROM async.run_finish_messages(timer);

    SELECT INTO _task_ids array_agg(id)
    FROM unnest(_task_ids) id
    WHERE EXISTS (SELECT 1 FROM async.worker w WHERE w.task_id = id);
  END IF;

  timer := async.timer('rp', timer);

  IF  array_upper(_task_ids, 1) >= 1
  THEN
    SELECT INTO timer *
    FROM async.finish_internal(
      _task_ids,
      NULL::async.finish_status_t,
      'async.reap_tasks',
      NULL,
      NULL::INTERVAL,
      timer);

    did_stuff := TRUE;
  ELSE 
    did_stuff := FALSE;
  END IF;

END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION async.query_with_timeout(
  _query TEXT, 
  _timeout INTERVAL DEFAULT '30 seconds'::INTERVAL,
  _connection_name TEXT DEFAULT 'async.query_with_timeout',
  _connection_string TEXT DEFAULT NULL,
  response OUT TEXT,
  failed OUT BOOL) RETURNS RECORD AS
$$
DECLARE
  _return TEXT;
  _query_start TIMESTAMPTZ DEFAULT clock_timestamp();
  g async.control;

  _connected BOOL;
BEGIN
  SELECT INTO g * FROM async.control;

  _connection_string := COALESCE(_connection_string,
    (SELECT connection_string FROM async.target WHERE target = g.self_target));

  PERFORM dblink_connect(
    _connection_name,
    _connection_string);

  _connected := true;

  PERFORM dblink_send_query(_connection_name, _query);

  LOOP
    EXIT WHEN dblink_is_busy(_connection_name) = 0 
      OR clock_timestamp() - _query_start > _timeout;
    PERFORM pg_sleep(0.001);
  END LOOP;

  IF dblink_is_busy(_connection_name) = 0
  THEN
    failed := false;
    BEGIN
      PERFORM * FROM dblink_get_result(_connection_name, false) AS R(v TEXT);
      response := dblink_error_message(_connection_name);
    EXCEPTION WHEN OTHERS THEN
      failed := false;
      response := SQLERRM;
    END;
    
    PERFORM * FROM dblink_get_result(_connection_name) AS R(v TEXT);  
  ELSE
    failed := true;
    response := 'Timeout exceeded';

    PERFORM dblink_cancel_query(_connection_name);
  END IF;

  PERFORM dblink_disconnect(_connection_name);
EXCEPTION 
  WHEN OTHERS THEN
    failed := true;
    response := SQLERRM;

    IF _connected
    THEN
      BEGIN
        PERFORM dblink_disconnect(_connection_name);
      EXCEPTION
      WHEN OTHERS THEN NULL;
      END;
    END IF;

END;
$$ LANGUAGE PLPGSQL;



/* ------------------------------------------------------------------------
 * task counts per minute (async.task_minute)
 *
 * Finished and failed tasks per minute, for monitoring (the pgflow console's
 * dashboard and throughput chart).  Counting them from async.task_complete
 * on every refresh would read the whole history, so each finished task is
 * counted once into async.task_minute and readers add only the live tail
 * (async.minute_counts()).  Housekeeping, tasks at priority -99 (the
 * maintenance VACUUMs, the counting task itself), isn't counted.
 *
 * Task ids (async.task_task_id_seq, cache 1) are handed out in time order,
 * so a single watermark is enough:
 *
 *   hi    every task with task_id < hi has finished (or is gone) and is
 *         counted.  Each run counts the finished tasks from hi up to the
 *         first unfinished one and moves hi there; it writes nothing but the
 *         counts and hi.  A long running (or long queued) task holds hi
 *         back, and with it the counting of the tasks after it: they are
 *         counted, in the minute they finished, once it is done.  hi is
 *         never more than a day behind; older history is skipped.
 *   live  readers count finished tasks with task_id >= hi on the fly, but
 *         from no more than an hour before the period they show, so a held
 *         back hi costs them at most that.
 *
 * hi only moves over ids whose inserting transactions are over.  The state
 * row keeps one sample (sequence value, xid horizon, time).  Once the
 * current snapshot's xmin has passed its horizon (every transaction that
 * could have taken those ids has ended) and it is a second old (an id can be
 * taken just before its transaction gets an xid), ids up to it are safe to
 * count and a new sample is taken.  So a transaction that pushes tasks and
 * commits minutes later is never skipped.
 *
 * The orchestrator queues the counting as a task on SELF, at most one at a
 * time, from the cycle that logs its statistics (about once a second):
 * async.queue_count_tasks().  When it starts, hi skips to the newest task;
 * history from while it was down isn't counted.  Counts are kept 7 days
 * (heavy maintenance).
 * ---------------------------------------------------------------------- */

/* The first task_id entered at or after _since (or the next id to be used,
 * if none).  task_id rises with time, so this searches the task_id index:
 * stepping back from the newest id in growing strides until it passes
 * _since, then bisecting.  It only reads recent ids, never the low end of a
 * long, regularly purged history, and takes a few dozen index lookups where
 * filtering on "entered" (which has no index) would read every task.
 */
CREATE OR REPLACE FUNCTION async.first_task_since(_since TIMESTAMPTZ)
  RETURNS BIGINT AS
$$
DECLARE
  _top BIGINT;
  _hi BIGINT;     /* known: the first task at or above it is >= _since */
  _lo BIGINT;     /* known: tasks at or below it are < _since */
  _stride BIGINT := 1;
  _mid BIGINT;
  _entered TIMESTAMPTZ;
  _probe_id BIGINT;
BEGIN
  SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END INTO _top
  FROM async.task_task_id_seq;

  _hi := _top + 1;
  LOOP
    _mid := _hi - _stride;
    IF _mid < 1
    THEN
      _lo := 0;
      EXIT;
    END IF;

    SELECT task_id, entered INTO _probe_id, _entered
    FROM async.task WHERE task_id >= _mid ORDER BY task_id LIMIT 1;

    IF _probe_id IS NULL OR _entered >= _since
    THEN
      _hi := _mid;
      _stride := _stride * 2;
    ELSE
      _lo := _probe_id;
      EXIT;
    END IF;
  END LOOP;

  WHILE _hi - _lo > 1
  LOOP
    _mid := _lo + (_hi - _lo) / 2;
    SELECT task_id, entered INTO _probe_id, _entered
    FROM async.task WHERE task_id >= _mid AND task_id < _hi ORDER BY task_id LIMIT 1;

    IF _probe_id IS NULL OR _entered >= _since
    THEN
      _hi := _mid;
    ELSE
      _lo := _probe_id;
    END IF;
  END LOOP;

  RETURN _hi;
END;
$$ LANGUAGE PLPGSQL STABLE;

/* Count finished tasks up to the first unfinished one (see above).  Runs as
 * a task on SELF, queued by async.queue_count_tasks(), or by hand.  One at a
 * time: a second one finding the state row locked just returns.
 */
CREATE OR REPLACE PROCEDURE async.count_tasks() AS
$$
DECLARE
  s async.task_count_state;
  _chunk BIGINT := 50000;
  _snap pg_snapshot := pg_current_snapshot();
  _start BIGINT;
  _new_hi BIGINT;
BEGIN
  SELECT * INTO s FROM async.task_count_state FOR UPDATE SKIP LOCKED;

  IF NOT FOUND
  THEN
    RETURN;
  END IF;

  /* the sample became safe: count up to it, and take the next one */
  IF s.sample_xid IS NOT NULL
    AND s.sample_xid <= pg_snapshot_xmin(_snap)
    AND s.sample_at < clock_timestamp() - '1 second'::INTERVAL
  THEN
    s.safe_seq := GREATEST(s.safe_seq, s.sample_seq);
    s.sample_xid := NULL;
  END IF;

  IF s.sample_xid IS NULL
  THEN
    SELECT q.last_value, pg_snapshot_xmax(_snap), clock_timestamp()
    INTO s.sample_seq, s.sample_xid, s.sample_at
    FROM async.task_task_id_seq q;
  END IF;

  IF s.safe_seq IS NOT NULL
  THEN
    /* never more than a day of history (the orchestrator was paused, or a
     * task ran for a day)
     */
    _start := GREATEST(s.hi, async.first_task_since(now() - '1 day'::INTERVAL));

    /* skip gaps left by deleted history */
    SELECT GREATEST(_start, COALESCE(min(task_id), _start)) INTO _start
    FROM async.task WHERE task_id >= _start;

    _new_hi := LEAST(s.safe_seq + 1, _start + _chunk);

    /* stop at the first unfinished task: everything below it is done.
     * Housekeeping isn't counted, so isn't waited for: this task is one.
     */
    _new_hi := LEAST(_new_hi, COALESCE((
      SELECT min(task_id)
      FROM async.task_running
      WHERE task_id >= _start AND task_id < _new_hi AND priority > -99), _new_hi));

    IF _new_hi > _start
    THEN
      INSERT INTO async.task_minute AS m (minute, finished, failed)
      SELECT
        date_trunc('minute', t.processed),
        count(*) FILTER (WHERE NOT t.failed),
        count(*) FILTER (WHERE t.failed)
      FROM async.task_complete t
      WHERE t.task_id >= _start AND t.task_id < _new_hi AND t.priority > -99
      GROUP BY 1
      ON CONFLICT (minute) DO UPDATE SET
        finished = m.finished + excluded.finished,
        failed = m.failed + excluded.failed;
    END IF;

    s.behind := _new_hi >= _start + _chunk;
    s.hi := GREATEST(s.hi, _new_hi);
  END IF;

  UPDATE async.task_count_state SET
    hi = s.hi,
    behind = s.behind,
    last_run = clock_timestamp(),
    safe_seq = s.safe_seq,
    sample_seq = s.sample_seq,
    sample_xid = s.sample_xid,
    sample_at = s.sample_at;
END;
$$ LANGUAGE plpgsql;

/* Queue async.count_tasks() on SELF when it's due, the way light maintenance
 * queues its VACUUMs; called from the cycle that logs statistics.  Due
 * means: 5 seconds since the last run (1 while catching up), the last one
 * queued is done (never more than one in the queue), and a task other than
 * housekeeping is waiting to be counted.  Housekeeping must never queue a
 * count by itself: each count is work, which makes light maintenance push
 * its VACUUMs, which would queue the next count, and the orchestrator would
 * never go to sleep.
 */
CREATE OR REPLACE PROCEDURE async.queue_count_tasks() AS
$$
DECLARE
  s async.task_count_state;
  _pending BOOL;
BEGIN
  SELECT * INTO s FROM async.task_count_state;

  IF NOT FOUND
    OR (s.last_run > clock_timestamp()
      - CASE WHEN s.behind THEN '1 second' ELSE '5 seconds' END::INTERVAL)
  THEN
    RETURN;
  END IF;

  IF EXISTS (SELECT 1 FROM async.task_running WHERE task_id = s.queued_id)
  THEN
    RETURN;
  END IF;

  /* EXECUTE, so each check is planned with the real watermark and walks the
   * task_id index: a cached generic plan guesses a third of the table
   * matches and scans task_complete, all of it when nothing does.
   */
  EXECUTE
    'SELECT EXISTS ('
    '  SELECT 1 FROM async.task WHERE task_id >= $1 AND priority > -99)'
  INTO _pending
  USING s.hi;

  IF NOT _pending
  THEN
    RETURN;
  END IF;

  UPDATE async.task_count_state SET
    queued_id = async.push_task(
      async.task('CALL async.count_tasks()', 'SELF', priority := -99),
      _source := 'async.count_tasks');

EXCEPTION WHEN OTHERS THEN
  /* never take the orchestrator down over statistics */
  PERFORM async.log('WARNING', 'async.queue_count_tasks: ' || SQLERRM);
END;
$$ LANGUAGE plpgsql;

/* Finished / failed tasks per minute since _since, housekeeping excluded:
 * the counted minutes plus the live tail.  Dynamic SQL so the planner sees
 * the real watermark and walks the task_id index instead of guessing at a
 * parameter.  The live tail starts where counting stopped, but never more
 * than an hour before _since, so a held back watermark doesn't turn every
 * read into a read of the history.
 */
CREATE OR REPLACE FUNCTION async.minute_counts(_since TIMESTAMPTZ)
  RETURNS TABLE (minute TIMESTAMPTZ, finished BIGINT, failed BIGINT) AS
$$
DECLARE
  _hi BIGINT := GREATEST(
    COALESCE((SELECT hi FROM async.task_count_state), 0),
    async.first_task_since(_since - '1 hour'::INTERVAL));
BEGIN
  RETURN QUERY EXECUTE format($q$
    SELECT x.minute, sum(x.finished)::BIGINT, sum(x.failed)::BIGINT
    FROM
    (
      SELECT m.minute, m.finished, m.failed
      FROM async.task_minute m
      WHERE m.minute >= $1
      UNION ALL
      SELECT
        date_trunc('minute', t.processed),
        count(*) FILTER (WHERE NOT t.failed),
        count(*) FILTER (WHERE t.failed)
      FROM async.task_complete t
      WHERE t.task_id >= %s AND t.processed >= $1 AND t.priority > -99
      GROUP BY 1
    ) x
    GROUP BY x.minute$q$, _hi)
  USING _since;
END;
$$ LANGUAGE plpgsql STABLE
/* the live tail is an index range read; parallel workers only add dynamic
 * shared memory pressure (Docker's 64MB /dev/shm ran out under load) */
SET max_parallel_workers_per_gather = 0;


/* Heavy maintenance: retention, once per heavy_maintenance_sleep (daily). */
CREATE OR REPLACE PROCEDURE async.heavy_maintenance(
  g async.control) AS
$$
DECLARE
  _start TIMESTAMPTZ;
BEGIN
  _start := clock_timestamp();

  PERFORM async.log('Performing heavy maintenance');
  COMMIT;

  UPDATE async.control SET last_heavy_maintenance = clock_timestamp();

  DELETE FROM async.task WHERE processed <= clock_timestamp() 
    - g.task_keep_duration;

  DELETE FROM async.task_minute WHERE minute < now() - '7 days'::INTERVAL;

  PERFORM async.log(format(
    'Performed heavy maintenance in %s seconds',
    round(extract('epoch' from clock_timestamp() - _start), 2)));
END;
$$ LANGUAGE PLPGSQL;


/* Light maintenance: idle pool cleanup, vacuuming the hot tables, request
 * latch cleanup.  Every light_maintenance_sleep while there is work.
 */
CREATE OR REPLACE PROCEDURE async.light_maintenance(
  g async.control) AS
$$
DECLARE
  _start TIMESTAMPTZ;
  cpt RECORD;
BEGIN
  _start := clock_timestamp();

  PERFORM async.log('DEBUG', 'Performing light maintenance');

  COMMIT;

  /* idle pools that aren't targets are dropped (and recreated by the next
   * task), unless their limit was set with async.set_pool_limit().  A
   * negative count means slots were released that were never taken: a
   * bug in task tracking, so it's logged, with what's actually running,
   * before the pool is reset.  As a WARNING: async.log('ERROR') raises,
   * which would stop the orchestrator.  Before the VACUUMs below are
   * queued: they are tasks on SELF, and a pool isn't reset while a task
   * uses it, so SELF never was.
   */
  FOR cpt IN SELECT * FROM async.concurrency_pool_tracker pt
    WHERE 
      workers < 0
      OR 
      (
        workers = 0
        AND concurrency_pool NOT IN (SELECT target FROM async.target)
        AND max_workers = COALESCE(
          (
            SELECT cp.max_workers
            FROM async.concurrency_pool cp
            WHERE cp.concurrency_pool = pt.concurrency_pool
          ),
          g.default_concurrency_pool_workers)
      )
  LOOP
    /* at most every 10 minutes per pool: a busy pool isn't reset until
     * it's idle, and light maintenance runs every few seconds */
    IF cpt.workers < 0
      AND NOT EXISTS (
        SELECT 1 FROM async.server_log l
        WHERE
          l.happened > now() - '10 minutes'::INTERVAL
          AND l.level = 'WARNING'
          AND l.message LIKE format('concurrency pool %s: worker count is %%', cpt.concurrency_pool))
    THEN
      PERFORM async.log('WARNING', format(
        'concurrency pool %s: worker count is %s (negative: slots released '
        'that were never taken); %s tracked tasks are running in it, %s '
        'yielded.  %s',
        cpt.concurrency_pool,
        cpt.workers,
        (
          SELECT count(*) FROM async.task_running t
          WHERE
            t.concurrency_pool = cpt.concurrency_pool
            AND t.tracked
            AND t.consumed IS NOT NULL
            AND t.yielded IS NULL
        ),
        (
          SELECT count(*) FROM async.task_running t
          WHERE
            t.concurrency_pool = cpt.concurrency_pool
            AND t.tracked
            AND t.yielded IS NOT NULL
        ),
        CASE
          WHEN EXISTS (
            SELECT 1 FROM async.task_running t
            WHERE t.concurrency_pool = cpt.concurrency_pool)
          THEN 'It is reset once no task uses it.'
          ELSE 'Resetting the pool.'
        END));
    END IF;

    PERFORM * FROM async.task_running t 
    WHERE t.concurrency_pool = cpt.concurrency_pool
    LIMIT 1;

    IF FOUND 
    THEN
      CONTINUE;
    END IF;

    DELETE FROM async.concurrency_pool_tracker 
    WHERE concurrency_pool = cpt.concurrency_pool;
  END LOOP;

  /* be very tight on vacuuming worker and pool tracking tables...they are
   * hit hard and slower scan times can really hurt overall performance.
   */
  PERFORM async.push_task(async.task('VACUUM ANALYZE async.task_running', 
    'SELF', 
    priority := -99));

  PERFORM async.push_task(async.task('VACUUM async.concurrency_pool_tracker', 
    'SELF', 
    priority := -99));

  PERFORM async.push_task(async.task('VACUUM async.worker', 
    'SELF', 
    priority := -99));

  UPDATE async.control SET last_light_maintenance = now();

  /* clean up client latch, but not for very recently set latches so as to
   * not race in front of the latch waiter
   */
  DELETE FROM async.request_latch 
  WHERE ready IS NOT NULL and now() - ready > '5 minutes'::INTERVAL;

  PERFORM async.log(
    'DEBUG', 
    format(
      'Performed light maintenance in %s seconds',
      round(extract('epoch' from clock_timestamp() - _start), 2)));
END;
$$ LANGUAGE PLPGSQL;


/* Finish message upkeep (see async.finish_message_0).  Its timing is fixed,
 * not configuration: rotation has a contract with async.finish() about
 * which table is written to when, and it has to happen whether or not
 * there is work.  Called every cycle; unless something is due, it costs a
 * few setting reads.  Its state lives in the session (async.finish_*
 * settings), so nothing is written to keep time.
 *
 *  - the read position is saved for a restart at most every 5 seconds
 *  - once an hour, in its second half, the table async.finish() isn't
 *    writing to is drained and truncated; when its lock is busy, it's tried
 *    again at most once a second
 *
 * Slots and the half hour are computed from the epoch, as in async.finish(),
 * so every session agrees regardless of its time zone.
 */
CREATE OR REPLACE PROCEDURE async.finish_message_maintenance() AS
$$
DECLARE
  _now TIMESTAMPTZ := clock_timestamp();
  _epoch NUMERIC := extract(epoch FROM _now);
  _hour TEXT := floor(_epoch / 3600)::BIGINT::TEXT;
  _idle_slot INT := 1 - floor(_epoch / 3600)::BIGINT % 2;
  _cursor TEXT := NULLIF(current_setting('async.finish_cursor', true), '');
BEGIN
  /* where finish messages have been read up to, for a restart */
  IF _cursor IS DISTINCT FROM NULLIF(
      current_setting('async.finish_cursor_saved', true), '')
    AND _now > COALESCE(
      NULLIF(current_setting('async.finish_cursor_saved_at', true), '')::TIMESTAMPTZ,
      '-infinity') + '5 seconds'::INTERVAL
  THEN
    UPDATE async.finish_cursor SET snapshot = _cursor::PG_SNAPSHOT;
    PERFORM set_config('async.finish_cursor_saved', _cursor, false);
    PERFORM set_config('async.finish_cursor_saved_at', _now::TEXT, false);
  END IF;

  /* Rotation.  NOWAIT, so the orchestrator never waits in the lock queue: a
   * writer still open from last hour, a backup or anything else reading the
   * table makes this a no-op until the next try.  Under the lock nothing
   * can add to the table, so applying messages once more drains it before
   * it's emptied.
   */
  IF _epoch % 3600 < 1800
    OR current_setting('async.finish_rotated', true) IS NOT DISTINCT FROM _hour
    OR _now < COALESCE(
      NULLIF(current_setting('async.finish_rotation_tried', true), '')::TIMESTAMPTZ,
      '-infinity') + '1 second'::INTERVAL
  THEN
    RETURN;
  END IF;

  PERFORM set_config('async.finish_rotation_tried', _now::TEXT, false);

  /* nothing to reclaim: done for this hour */
  IF (_idle_slot = 0 AND NOT EXISTS (SELECT 1 FROM async.finish_message_0))
    OR (_idle_slot = 1 AND NOT EXISTS (SELECT 1 FROM async.finish_message_1))
  THEN
    PERFORM set_config('async.finish_rotated', _hour, false);
    RETURN;
  END IF;

  COMMIT;

  BEGIN
    EXECUTE format(
      'LOCK TABLE async.finish_message_%s IN ACCESS EXCLUSIVE MODE NOWAIT',
      _idle_slot);

    PERFORM async.run_finish_messages();

    EXECUTE format('TRUNCATE async.finish_message_%s', _idle_slot);

    PERFORM set_config('async.finish_rotated', _hour, false);

    PERFORM async.log('DEBUG', format(
      'Truncated async.finish_message_%s', _idle_slot));
  EXCEPTION
    WHEN lock_not_available THEN
      PERFORM async.log('DEBUG', format(
        'async.finish_message_%s is in use; truncating it later',
        _idle_slot));
    WHEN OTHERS THEN
      PERFORM async.log('WARNING', format(
        'rotating async.finish_message_%s: %s', _idle_slot, SQLERRM));
  END;

  COMMIT;
END;
$$ LANGUAGE PLPGSQL;


/* Runs whichever maintenance is due; each kind has its own guard.  Heavy
 * maintenance is followed by light, as after any work.
 */
CREATE OR REPLACE PROCEDURE async.maintenance(
  _did_work BOOL) AS
$$
DECLARE
  g async.control;
BEGIN
  SELECT INTO g * FROM async.control;

  IF now() > g.last_heavy_maintenance + g.heavy_maintenance_sleep
    OR g.last_heavy_maintenance IS NULL
  THEN
    CALL async.heavy_maintenance(g);
    _did_work := true;
  END IF;

  IF
    (now() > g.last_light_maintenance + g.light_maintenance_sleep AND _did_work)
    OR g.last_light_maintenance IS NULL
  THEN
    CALL async.light_maintenance(g);
  END IF;

  CALL async.finish_message_maintenance();
END;
$$ LANGUAGE PLPGSQL;


/* The finish messages whose transaction is visible in _cur but wasn't in
 * _prev, grouped by request (see async.run_finish_messages()).  The tables
 * are never analyzed (no vacuum), so sequential scans are off here: missing
 * statistics mustn't lead the planner to read an hour of messages.  A
 * function of its own so the setting doesn't reach finish_internal().
 *
 * This runs once or twice every cycle, so it must not plan its query on
 * every call (about half its cost when there's nothing to read, which showed
 * as orchestrator CPU even while idle): a SQL function with SET clauses isn't
 * inlined and is planned per call, and PL/pgSQL, left to choose, keeps
 * choosing custom plans for this query.  So PL/pgSQL with a forced generic
 * plan, made once per session (with sequential scans off, as above).
 */
CREATE OR REPLACE FUNCTION async.finish_messages_between(
  _prev PG_SNAPSHOT,
  _cur PG_SNAPSHOT) RETURNS TABLE(
    task_ids BIGINT[],
    status async.finish_status_t,
    error_message TEXT,
    duration INTERVAL) AS
$$
BEGIN
  RETURN QUERY
    SELECT
      array_agg(m.task_id ORDER BY m.xid),
      m.status,
      m.error_message,
      m.duration
    FROM
    (
      SELECT * FROM async.finish_message_0 f
      WHERE f.xid >= pg_snapshot_xmin(_prev)
      UNION ALL
      SELECT * FROM async.finish_message_1 f
      WHERE f.xid >= pg_snapshot_xmin(_prev)
    ) m
    WHERE
      NOT pg_visible_in_snapshot(m.xid, _prev)
      /* not those committed after _cur was taken but before this query's
       * snapshot: they're the next call's
       */
      AND pg_visible_in_snapshot(m.xid, _cur)
    GROUP BY m.status, m.error_message, m.duration
    ORDER BY min(m.xid);
END;
$$ LANGUAGE PLPGSQL STABLE
SET enable_seqscan = off
SET plan_cache_mode = force_generic_plan;


/* Applies the finish messages that became visible since the last call.
 *
 * Position is kept by transaction snapshot, not by a sequence: ids are handed
 * out at insert but transactions commit in another order, so a high-water
 * mark on an id would skip a message whose transaction commits late.  Each
 * call takes a snapshot S and applies exactly the messages whose
 * transaction is visible in S but wasn't in the previous call's snapshot:
 * nothing is missed and nothing is applied twice.  The rows to look at start
 * at the previous snapshot's xmin, so the range read is bounded by the
 * oldest transaction holding a transaction id, not by the oldest snapshot: a
 * long read-only query doesn't widen it.
 *
 * The position lives in the session (async.finish_cursor), and is saved to
 * async.finish_cursor every few seconds.  After a restart, messages from
 * the seconds before it may be applied again.  For tasks already finished
 * that does nothing (they're no longer in task_running); a DEFERRED or
 * PAUSED request for a task back in the queue is applied again, which
 * delays it.  Accepted: it takes a restart, and costs only a delay.
 *
 * Messages are applied in commit visibility order, grouped by request as
 * finish_internal() takes them.
 */
CREATE OR REPLACE FUNCTION async.run_finish_messages(
  timer INOUT JSONB DEFAULT NULL,
  did_stuff OUT BOOL) RETURNS RECORD AS
$$
DECLARE
  _cur PG_SNAPSHOT := pg_current_snapshot();
  _prev PG_SNAPSHOT;
  r RECORD;
BEGIN
  did_stuff := false;

  _prev := COALESCE(
    NULLIF(current_setting('async.finish_cursor', true), '')::PG_SNAPSHOT,
    (SELECT snapshot FROM async.finish_cursor),
    '1:1:'::PG_SNAPSHOT);  /* nothing seen: everything is new */

  FOR r IN SELECT * FROM async.finish_messages_between(_prev, _cur)
  LOOP
    SELECT INTO timer * FROM async.finish_internal(
      r.task_ids,
      r.status,
      'async.finish',
      r.error_message,
      r.duration,
      timer);

    did_stuff := true;
  END LOOP;

  PERFORM set_config('async.finish_cursor', _cur::TEXT, false);
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION async.push_internal_query(
  _query TEXT) RETURNS BIGINT AS
$$
  SELECT async.push_task(
    (
      NULL,
      self_target,
      -99,
      _query,
      NULL,
      NULL,
      NULL
    )::async.task_push_t,
    _source := 'async.internal_query')
  FROM async.control;
$$ LANGUAGE SQL;
  

CREATE OR REPLACE VIEW async.v_internal_query AS
  SELECT 
    task_id,
    query
  FROM async.task_running t
  WHERE 
    async.task_execution_state(t) = 'READY'
    AND t.concurrency_pool = (SELECT self_target FROM async.control)
    AND source = 'async.internal_query';


CREATE OR REPLACE FUNCTION async.run_internal(
  timer INOUT JSONB DEFAULT NULL,
  did_stuff OUT BOOL) RETURNS RECORD AS 
$$
DECLARE
  r RECORD;
BEGIN
  did_stuff := false;

  SELECT INTO timer, did_stuff * FROM async.run_finish_messages(timer);

  timer := async.timer('in1', timer);

  FOR r IN SELECT * FROM async.v_internal_query
  LOOP
    PERFORM async.log(format('Running internal query: %s', r.query));

    BEGIN
      EXECUTE r.query;
    EXCEPTION WHEN OTHERS THEN
      UPDATE async.task SET 
        consumed = now(),
        processed = now(),
        failed = true,
        processing_error = SQLERRM
      WHERE task_id = r.task_id;

      PERFORM async.log(
        'WARNING',
        format(
          'internal query: %s failed with %s', 
          r.query,
          SQLERRM));
    END;

    UPDATE async.task SET 
      consumed = now(),
      processed = now()
    WHERE task_id = r.task_id;

    did_stuff := true;
  END LOOP;

  timer := async.timer('in3', timer);

  /* XXX: handle non finished tasks (with partial index supporting) */
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE PROCEDURE async.do_work(
  did_work INOUT BOOL,
  _print_stats BOOL,
  _print_stats_period FLOAT8,
  _idle BOOL) AS
$$
DECLARE
  _timer JSONB;

  _did_internal BOOL;
  _did_run BOOL;
  _did_reap BOOL;

  _tasks_run INT;

  _context TEXT;
  _message TEXT;

BEGIN
  /* about once a second: update various tracked statistics */
  IF _print_stats
  THEN
    _timer := async.timer();

    SELECT INTO _did_internal, _timer did_stuff, timer 
    FROM async.run_internal(_timer);    

    SELECT INTO _did_reap, _timer did_stuff, timer 
    FROM async.reap_tasks(_timer);

    SELECT INTO _did_run, _timer did_stuff, timer 
    FROM async.run_tasks(_timer);

    CALL async.run_routines('LOOP');
    _timer := async.timer('rt', _timer);

    CALL async.queue_count_tasks();
    _timer := async.timer('cnt', _timer);

    SELECT INTO _tasks_run last_value - CASE WHEN is_called THEN 0 ELSE 1 END
    FROM task_counter;

    IF _tasks_run > 0 OR did_work
    THEN
      PERFORM async.log_timer(
        _timer, 
        format(
          'tasks/sec: %s ', 
          lpad(((_tasks_run / NULLIF(_print_stats_period, 0))::INT)::TEXT, 6)));
      PERFORM setval('task_counter', 1, false);
    END IF;
  ELSE
    _did_internal :=  (async.run_internal()).did_stuff;
    _did_reap := (async.reap_tasks()).did_stuff;
    _did_run := (async.run_tasks()).did_stuff;
    CALL async.run_routines('LOOP');
  END IF;

  did_work := _did_internal OR _did_run OR _did_reap;

  IF did_work AND _idle
  THEN
    UPDATE async.control SET last_light_maintenance = NULL;
  END IF;

EXCEPTION
  WHEN OTHERS THEN 
    GET STACKED DIAGNOSTICS 
      _context = PG_EXCEPTION_CONTEXT,
      _message = MESSAGE_TEXT;

    PERFORM async.log('ERROR', 
      format(E'Unhandled error: %s context: %s', 
        _message,
        _context));
END;  
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE FUNCTION async.push_routine(
  _routine_type async.routine_type_t,
  _routine TEXT) RETURNS VOID AS
$$
BEGIN
  IF _routine_type = 'STARTUP'
  THEN
    UPDATE async.control SET startup_routines = startup_routines ||
      _routine
    WHERE startup_routines IS NULL OR NOT _routine = any(startup_routines);
  ELSEIF _routine_type = 'LOOP'
  THEN
    UPDATE async.control SET loop_routines = loop_routines ||
      _routine
    WHERE loop_routines IS NULL OR NOT _routine = any(loop_routines);
  END IF;
END;
$$ LANGUAGE PLPGSQL;




CREATE OR REPLACE FUNCTION async.clear_latches() RETURNS VOID AS
$$
DECLARE
  r RECORD;
BEGIN
  UPDATE async.request_latch SET ready = now()
  WHERE ready IS NULL;
END;
$$ LANGUAGE PLPGSQL;

/* Takes the orchestrator mutex: a session-level advisory lock on _lock_id
 * (async.control.advisory_mutex_id), so only one orchestrator runs per
 * database.  Without _force, gives up at once when another session has it.
 *
 * With _force, takes it over:
 *  1. ask the running orchestrator to stop (enabled = false): it exits at
 *     the end of its cycle, and an orchestrator started meanwhile (pg_cron,
 *     a supervisor loop) exits at once instead of taking the free lock.
 *     The request is repeated on every try, since an orchestrator that
 *     stops on request sets enabled back to true as it exits
 *  2. try for the lock every 0.1 seconds, for up to 5 seconds
 *  3. still held: terminate the holder (this database's lock on _lock_id;
 *     advisory locks are per database), and try for 5 more seconds
 *  4. enabled = true again, whether or not the lock was taken, so neither
 *     this orchestrator nor the next one started exits as disabled
 */
CREATE OR REPLACE PROCEDURE async.acquire_mutex(
  _lock_id INT,
  _force BOOL DEFAULT FALSE,
  acquired INOUT BOOL DEFAULT FALSE) AS
$$
DECLARE
  _pid INT;
BEGIN
  acquired := pg_try_advisory_lock(_lock_id);

  IF acquired OR NOT _force
  THEN
    RETURN;
  END IF;

  FOR _try IN 1..100
  LOOP
    UPDATE async.control SET enabled = false;
    COMMIT;

    /* the holder, once the polite request has had 5 seconds: its lock is
     * this database's advisory lock on the bigint key _lock_id, which
     * pg_locks splits into classid (high half) and objid (low half)
     */
    IF _try = 51
    THEN
      SELECT INTO _pid pid
      FROM pg_locks
      WHERE
        locktype = 'advisory'
        AND granted
        AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
        AND classid = ((_lock_id::BIGINT >> 32) & 4294967295)::OID
        AND objid = (_lock_id::BIGINT & 4294967295)::OID
        AND objsubid = 1;

      IF _pid IS NOT NULL
      THEN
        IF _pid IS DISTINCT FROM (SELECT pid FROM async.control)
        THEN
          PERFORM async.log(
            'WARNING',
            format(
              'Lock owning pid %s does not match expected pid %s',
              _pid,
              (SELECT pid FROM async.control)));
        END IF;

        PERFORM async.log(format(
          'Orchestrator %s did not stop; terminating it', _pid));
        PERFORM pg_terminate_backend(_pid);
      END IF;
    END IF;

    acquired := pg_try_advisory_lock(_lock_id);
    EXIT WHEN acquired;

    IF _try = 1
    THEN
      PERFORM async.log('Asked the running orchestrator to stop; waiting for its lock');
    END IF;

    PERFORM pg_sleep(0.1);
  END LOOP;

  UPDATE async.control SET enabled = true;
  COMMIT;

  IF NOT acquired
  THEN
    PERFORM async.log('ERROR', 'Unable to acquire lock...try again later?');
  END IF;

  PERFORM async.log('Lock forcefully acquired');
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE PROCEDURE async.run_routines(
  _routine_type async.routine_type_t) AS
$$
DECLARE
  _routine TEXT;
BEGIN
  FOR _routine IN 
    SELECT unnest(
      CASE _routine_type
        WHEN 'STARTUP' THEN startup_routines
        WHEN 'LOOP' THEN loop_routines
      END)
    FROM async.control
  LOOP
    EXECUTE 'CALL ' || _routine;
  END LOOP;
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE PROCEDURE async.cycle(
  _last_did_stuff INOUT TIMESTAMPTZ DEFAULT NULL,
  _show_message INOUT BOOL DEFAULT NULL,
  _last_printed_stats INOUT TIMESTAMPTZ DEFAULT '01/01/2000'::TIMESTAMPTZ,
  _exit INOUT BOOL DEFAULT false) AS
$$
DECLARE
  g async.control;

  _did_stuff BOOL DEFAULT FALSE;

  _back_off INTERVAL DEFAULT '30 seconds';
  _stats_output_frequency INTERVAL DEFAULT '.1 second';
  _print_stats BOOL DEFAULT false;
  _print_stats_period FLOAT8;
BEGIN
  SELECT INTO g * FROM async.control;

  IF NOT g.Paused
  THEN
    IF now() - _last_printed_stats > _stats_output_frequency
    THEN
      _print_stats := true;
      _print_stats_period := extract('epoch' FROM  now() - _last_printed_stats);
      _last_printed_stats := now();
    END IF;

    CALL async.do_work(
      _did_stuff, 
      _print_stats, 
      _print_stats_period, 
      NOT _show_message);

    PERFORM async.clear_latches();

    IF _last_did_stuff IS NULL
    THEN 
      RETURN;
    END IF;
  END IF;

  /* flush transaction state */
  COMMIT;

  IF NOT g.enabled
  THEN
    _exit := true;
    UPDATE async.control SET enabled = true;
    RETURN;
  END IF;    


  CALL async.maintenance(_did_stuff);

  IF _did_stuff
  THEN
    IF NOT _show_message
    THEN
      PERFORM async.log('Got work!');

      /* run a quick maintenance when waking up */
      UPDATE async.control SET last_light_maintenance = NULL;
      CALL async.maintenance(false);

      _show_message := true;
    END IF;

    _last_did_stuff := now();
  ELSE
    /* wait a little bit before showing message */      
    IF _show_message OR g.paused
    THEN
      IF clock_timestamp() - _last_did_stuff > _back_off  
        OR _last_did_stuff IS NULL
      THEN
        IF g.paused 
        THEN
          _last_did_stuff := now(); 
          _show_message := true;
          PERFORM async.log('Server paused.');
        ELSE 
          _show_message := false;  

          PERFORM async.log('Nothing to do. sleeping...');
        END IF;
      END IF;
      PERFORM pg_sleep(g.busy_sleep);
    ELSE   
      PERFORM pg_sleep(g.idle_sleep);  
    END IF;
  END IF;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE PROCEDURE async.main_loop(
  _manual_mode BOOL DEFAULT false) AS
$$
DECLARE
  _last_did_stuff TIMESTAMPTZ DEFAULT now();
  _show_message BOOL DEFAULT true;
  _last_printed_stats TIMESTAMPTZ DEFAULT now();
  _exit BOOL DEFAULT false;
BEGIN
  IF NOT _manual_mode
  THEN
    LOOP
      CALL async.cycle(
        _last_did_stuff, 
        _show_message, 
        _last_printed_stats, 
        _exit);
      EXIT WHEN _exit;
    END LOOP;  
  END IF;

  PERFORM async.log(
    'Entering manual mode (CALL async.cycle() to iterate, '
    'CALL async.main_loop() to resume)');  
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE PROCEDURE async.main(
  _force BOOL DEFAULT false,
  _manual_mode BOOL DEFAULT false) AS
$$
DECLARE 
  g async.control;

  _acquired BOOL;
  _routine TEXT;
BEGIN
  SELECT INTO g * FROM async.control;

  /* the client and server parts are versioned together: a different major
   * version means the scripts were only partly applied
   */
  IF split_part(g.version, '.', 1) IS DISTINCT FROM split_part(
    (SELECT version FROM async.client_control), '.', 1)
  THEN
    RAISE EXCEPTION 'async server version % does not match client version %: re-run the async scripts',
      g.version, (SELECT version FROM async.client_control);
  END IF;

  /* yeet! */
  IF NOT g.enabled AND NOT _force
  THEN
    IF NOT g.enabled
    THEN
      PERFORM async.log('Orchestrator is disabled (see async.control). Exiting');
    END IF;

    RETURN;
  END IF;

  /* attempt to acquire process lock */
  CALL async.acquire_mutex(g.advisory_mutex_id, _force, _acquired);

  IF NOT _acquired
  THEN
    RETURN;
  END IF;

  UPDATE async.control SET 
    running_since = clock_timestamp();

  /* attempt to acquire process lock */
  PERFORM async.log(format(
    'Initializing asynchronous query processor (async %s)', g.version));

  IF g.version IS DISTINCT FROM (SELECT version FROM async.client_control)
  THEN
    PERFORM async.log('WARNING', format(
      'async server version %s differs from client version %s',
      g.version, (SELECT version FROM async.client_control)));
  END IF;

  COMMIT;

  /* if being run from pg_cron, lower client messages to try and minimize log
   * pollution.
   */
  IF (SELECT backend_type FROM pg_stat_activity WHERE pid = pg_backend_pid())
    = 'pg_cron'
  THEN
    PERFORM async.log('pg_cron detected.  Client logging set to WARNING');
    SET client_min_messages = 'WARNING';
  END IF;

  /* dragons live forever, but not so little boys */
  SET statement_timeout = 0;

  /* jit can lead to performance problems in main orchestrator loop */
  SET jit = off;

  /* commit durability for the orchestrator's own transactions (see
   * async.control.synchronous_commit); NULL leaves the inherited setting
   */
  IF g.synchronous_commit IS NOT NULL
  THEN
    PERFORM set_config('synchronous_commit', g.synchronous_commit, false);
  END IF;

  PERFORM async.log(format(
    'Orchestrator synchronous_commit: %s%s',
    current_setting('synchronous_commit'),
    CASE WHEN g.synchronous_commit IS NULL THEN ' (inherited)' ELSE '' END));

  /* install internal target to self for running queries passed through task */
  INSERT INTO async.target VALUES(
    g.self_target,
    g.self_concurrency,
    async.self_connection_string(),
    false,
    NULL,
    false)
  ON CONFLICT DO NOTHING;

  /* create special SELF target for tasks pushed to orchestrator from self  */
  INSERT INTO async.target VALUES(
   'SELF',
    g.self_concurrency,
    async.self_connection_string(),
    false,
    NULL,
    false)
  ON CONFLICT DO NOTHING;  

  PERFORM async.log('Testing connections');
  PERFORM async.test_connections();
  
  /* run maintenance now as a precaution */
  CALL async.maintenance(true);

  /* clear any oustanding latches */
  DELETE FROM async.request_latch;

  /* clear out any tasks that may have been left in running state arm-wrestling
   * with the query planner while doing do
   */
  SET LOCAL enable_seqscan TO false;
  SET LOCAL enable_bitmapscan TO false;

  PERFORM async.log('Cleaning up unfinished tasks (if any)');
  UPDATE async.task t SET 
    processed = now(),
    failed = true,
    processing_error = 'presumed failed due to async startup'
  WHERE 
    async.task_execution_state(t) IN('RUNNING', 'YIELDED')
    AND processed IS NULL; 

  SET LOCAL enable_seqscan TO DEFAULT;
  SET LOCAL enable_bitmapscan TO DEFAULT;

  /* task counts start over from the newest task (see async.count_tasks()) */
  UPDATE async.task_count_state SET
    hi = GREATEST(hi, (
      SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END
      FROM async.task_task_id_seq)),
    behind = false,
    safe_seq = NULL,
    sample_seq = NULL,
    sample_xid = NULL,
    sample_at = NULL;

  /* run startup routines for user supplied cleanup */
  CALL async.run_routines('STARTUP');

  /* keep track of tasks run */
  CREATE TEMP SEQUENCE IF NOT EXISTS task_counter;
  PERFORM setval('task_counter', 1, false);

  /* reset worker table with a startup flag here so that the initialization to 
   * extend at runtime if needed.
   */
  PERFORM async.log('Initializing workers');
  PERFORM async.initialize_workers(g, true);    

  UPDATE async.control SET 
    pid = pg_backend_pid(),
    enabled = true;

  PERFORM async.log('Initialization of query processor complete');    

  /* eneter processing */
  CALL async.main_loop(_manual_mode);
END;
$$ LANGUAGE PLPGSQL;


END;
$code$;


/* How the server reaches itself, given at install time: set
 * async.self_connection_string in the session before loading the scripts or
 * running CREATE EXTENSION (or ALTER EXTENSION ... UPDATE), e.g.
 *
 *   SET async.self_connection_string = 'host=... user=... password=...';
 *   CREATE EXTENSION async CASCADE;
 *
 * When it's set, it replaces the configured connection string, for the self
 * targets as well.  Then check the server can reach itself, and warn (the
 * orchestrator won't start) if it can't.
 */
DO
$self_connection$
DECLARE
  _cs TEXT := NULLIF(
    trim(current_setting('async.self_connection_string', true)), '');
BEGIN
  IF _cs IS NOT NULL
  THEN
    UPDATE async.control SET self_connection_string = _cs;

    UPDATE async.target SET connection_string = _cs
    WHERE target IN ((SELECT self_target FROM async.control), 'SELF');
  END IF;

  BEGIN
    PERFORM 1 FROM dblink(async.self_connection_string(), 'SELECT 0')
      AS R(V INT);
  EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'async can''t connect to itself: %', SQLERRM
      USING HINT = 'The orchestrator won''t start until it can.  Set '
        'async.control.self_connection_string (async.configure()), or set '
        'async.self_connection_string before installing or updating.';
  END;
END;
$self_connection$;

/* the installed server version: keep this the last statement in the file,
 * and keep it equal to the one at the end of async.sql
 */
UPDATE async.control SET version = '5.1';
