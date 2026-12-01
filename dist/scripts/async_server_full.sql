
DO
$bootstrap$
BEGIN

CREATE EXTENSION IF NOT EXISTS dblink;

PERFORM 1 FROM pg_extension WHERE extname = 'dblink';

BEGIN
  PERFORM 1 FROM async.client_control;
  RETURN;
EXCEPTION WHEN undefined_table THEN NULL;
END;

CREATE SCHEMA IF NOT EXISTS async;

CREATE TABLE async.client_control
(
  client_only BOOL DEFAULT TRUE,
  connection_string TEXT DEFAULT '',
  version TEXT DEFAULT '1.0'
);

CREATE UNIQUE INDEX ON async.client_control((1));
INSERT INTO async.client_control DEFAULT VALUES;

DO
$$
BEGIN
  PERFORM 1 FROM async.control;
EXCEPTION WHEN undefined_table THEN
  UPDATE async.client_control SET client_only = true;
END;
$$;

CREATE TYPE async.finish_status_t AS ENUM(
  'FINISHED',  /* all systems go! */
  'FAILED', /* task returned with an error */
  'CANCELED', /* task canceled by something outside of normal processing */
  'PAUSED', /* will cancel task, but reset for processing */
  'TIMED_OUT', /* ran out of time */
  'YIELDED', /* pending asynchronous task */
  'DOA', /* dead on arrival, basically, a NOP */
  'DEFERRED'); /* paused for a period of time */


/* Defines task so that it can be pushed */
CREATE TYPE async.task_push_t AS
(
  task_data JSONB,
  target TEXT,
  priority INT,
  query TEXT,
  concurrency_pool TEXT,
  manual_timeout INTERVAL,
  track_yielded BOOL
);


CREATE TYPE async.task_run_type_t AS ENUM
(
  'EXECUTE', /* task run as normal */
  'DOA', /* do not run and presume failed */
  'EMPTY', /* do not run and presume success */
  'EXECUTE_NOASYNC' /* run and disable the task asynchronous flag */
);

END;
$bootstrap$;

DO
$code$
BEGIN

BEGIN
  PERFORM 1 FROM async.client_control LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Async client library incorrectly installed';
  RETURN;
END;

/* getter/setter to fetch server id or update it if passed. */
CREATE OR REPLACE FUNCTION async.server(
  _new_connection_string INOUT TEXT DEFAULT NULL) RETURNS TEXT AS
$$
BEGIN
  INSERT INTO async.client_control DEFAULT VALUES ON CONFLICT DO NOTHING;
  
  IF _new_connection_string IS NOT NULL
  THEN
    UPDATE async.client_control SET connection_string = _new_connection_string;
  END IF;

  SELECT INTO _new_connection_string connection_string 
  FROM async.client_control;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE FUNCTION async.configure(
  _configuration JSONB) RETURNS VOID AS
$$
BEGIN
  INSERT INTO async.control DEFAULT VALUES ON CONFLICT DO NOTHING;

  UPDATE async.control c SET
    workers = COALESCE(t.workers, c.workers),
    idle_sleep = COALESCE(t.idle_sleep, c.idle_sleep),
    heavy_maintenance_sleep = COALESCE(t.heavy_maintenance_sleep, c.heavy_maintenance_sleep),
    task_keep_duration = COALESCE(t.task_keep_duration, c.task_keep_duration),
    default_timeout = COALESCE(t.default_timeout, c.default_timeout),
    self_target = COALESCE(t.self_target, c.self_target),
    self_connection_string = COALESCE(t.self_connection_string, c.self_connection_string),
    self_concurrency = COALESCE(t.self_concurrency, c.self_concurrency),
    light_maintenance_sleep = COALESCE(t.light_maintenance_sleep, c.light_maintenance_sleep),
    default_concurrency_pool_workers = COALESCE(t.default_concurrency_pool_workers, c.default_concurrency_pool_workers)
  FROM 
  (
    SELECT * FROM jsonb_populate_record(
      null::async.control,
      _configuration->'control')
  ) t;

  CREATE TEMP TABLE tmp_target (LIKE async.target) ON COMMIT DROP;
  INSERT INTO tmp_target SELECT * FROM jsonb_populate_recordset(
    null::tmp_target,
    _configuration->'targets');

  /* forge target for async maintenance */
  INSERT INTO tmp_target SELECT
    self_target,
    self_concurrency,
    self_connection_string,
    false
  FROM async.control;

  INSERT INTO async.target SELECT * FROM tmp_target 
    ON CONFLICT ON CONSTRAINT target_pkey DO UPDATE SET
       max_concurrency = COALESCE(excluded.max_concurrency, target.max_concurrency),
       connection_string = COALESCE(excluded.connection_string, target.connection_string),
       asynchronous_finish = COALESCE(excluded.asynchronous_finish, target.asynchronous_finish),
       default_timeout = COALESCE(excluded.default_timeout, target.default_timeout),
       concurrency_track_yielded = COALESCE(excluded.concurrency_track_yielded, target.concurrency_track_yielded);

  DELETE FROM async.worker WHERE target NOT IN (SELECT target FROM tmp_target);
  DELETE FROM async.target WHERE target NOT IN (SELECT target FROM tmp_target);

  CREATE TEMP TABLE tmp_concurrency_pool(LIKE async.concurrency_pool);

  INSERT INTO tmp_concurrency_pool SELECT * FROM jsonb_populate_recordset(
    null::tmp_concurrency_pool,
    _configuration->'concurrency_pools');  

  INSERT INTO async.concurrency_pool(concurrency_pool)
  SELECT t.concurrency_pool FROM tmp_concurrency_pool t
  WHERE t.concurrency_pool NOT IN (
    SELECT concurrency_pool FROM async.concurrency_pool);  
  
  UPDATE async.concurrency_pool p SET
    max_workers = COALESCE(t.max_workers, p.max_workers)
  FROM tmp_concurrency_pool t
  WHERE t.concurrency_pool = p.concurrency_pool;

  DELETE FROM async.concurrency_pool WHERE concurrency_pool NOT IN(
    SELECT t.concurrency_pool FROM tmp_concurrency_pool t);

  DROP TABLE tmp_concurrency_pool;

  INSERT INTO async.concurrency_pool SELECT 
    target,
    max_concurrency
  FROM async.target 
    ON CONFLICT ON CONSTRAINT concurrency_pool_pkey DO UPDATE SET
      max_workers = EXCLUDED.max_workers;
END;
$$ LANGUAGE PLPGSQL;




/* 
 * Routine to finish tasks.  Unlike most server API routines, this is designed
 * to be called from inside or outside the server process.
 */
CREATE OR REPLACE FUNCTION async.finish(
  _task_ids BIGINT[],
  _status async.finish_status_t,
  _error_message TEXT,
  _duration INTERVAL) RETURNS VOID AS
$$
DECLARE
  _processed TIMESTAMPTZ;
  _internal_priority INT DEFAULT -99;
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM * FROM dblink(
      async.server(), 
      format(
        'SELECT 0 FROM async.finish(%s, %s, %s, %s)',
        quote_literal($1),
        quote_literal($2),
        quote_nullable($3),
        quote_nullable($4))) AS R(V INT);

    RETURN;
  END IF; 

  /* is this a foreground request? If so, convert to task */
  IF pg_backend_pid() = (SELECT pid FROM async.control) 
  THEN
    PERFORM async.finish_internal(
      _task_ids, 
      _status, 
      'async.finish',
      _error_message,
      _duration);  
  ELSE
    PERFORM async.push_tasks(
      array[(
        jsonb_build_object(
          'task_ids', _task_ids,
          'status', _status,
          'error_message', _error_message,
          'duration', _duration
        ),
        self_target,
        _internal_priority,
        NULL,
        NULL,
        NULL,
        NULL
      )::async.task_push_t],
      _source := 'async.finish')
    FROM async.control; 
  END IF;
END;    
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION async.finish(
  _task_ids BIGINT[],
  _status async.finish_status_t,
  _error_message TEXT) RETURNS VOID AS
$$
  SELECT async.finish($1, $2, $3, null);
$$ LANGUAGE SQL;

CREATE OR REPLACE FUNCTION async.defer(
  _task_ids BIGINT[],
  _duration INTERVAL) RETURNS VOID AS
$$
BEGIN
  PERFORM async.finish($1, 'DEFERRED', NULL, $2);
  PERFORM async.wait_for_latch();
END;
$$ LANGUAGE PLPGSQL;


/* wrapper to finish to cancel tasks */
CREATE OR REPLACE FUNCTION async.cancel(
  _task_ids BIGINT[],
  _error_message TEXT DEFAULT 'manual cancel') RETURNS VOID AS
$$
BEGIN
  PERFORM async.finish($1, 'CANCELED', _error_message);
END;
$$ LANGUAGE PLPGSQL;


/* helper function to build task_push_t with arguments defaulted */
CREATE OR REPLACE FUNCTION async.task(
  _query TEXT,
  target TEXT,
  task_data JSONB DEFAULT NULL,
  priority INT DEFAULT 0,
  concurrency_pool TEXT DEFAULT NULL,
  manual_timeout INTERVAL DEFAULT NULL,
  track_yielded BOOL DEFAULT NULL) RETURNS async.task_push_t AS
$$
  SELECT ($3, $2, $4, $1, $5, $6, $7)::async.task_push_t;
$$ LANGUAGE SQL IMMUTABLE;


/* add tasks to the processing queue.  tasks can be added DOA to preserve 
 * history and to support external trigger based processing, replication, etc.
 *
 * can be called directly but only from the orchestration server itself.
 * If on client or unsure if on server, use the push_tasks() wrapper.
 */
CREATE OR REPLACE FUNCTION async.push_tasks(
  _tasks async.task_push_t[],
  _run_type async.task_run_type_t DEFAULT 'EXECUTE',
  _source TEXT DEFAULT NULL) RETURNS SETOF BIGINT AS
$$
DECLARE
  _debug BOOL DEFAULT false;
  _tasks_out BIGINT[];
  _pools_out TEXT[];
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    RETURN QUERY SELECT * FROM dblink(
      async.server(),
      format(
        'SELECT * FROM async.push_tasks(%s, %s, %s)',
        quote_literal($1),
        quote_literal($2),
        quote_nullable($3))) AS R(V BIGINT);

    RETURN;
  END IF;

  IF _debug
  THEN
    RAISE NOTICE 'Received tasks % status % source %',
      to_jsonb(_tasks),
      _run_type,
      _source;
  END IF;

  WITH data AS
  (
    INSERT INTO async.task(
      task_data,
      target,
      priority,
      query,
      asynchronous_finish,
      failed,
      finish_status,
      consumed,
      processed,
      source,
      concurrency_pool,
      manual_timeout,
      track_yielded)
    SELECT
      q.task_data,
      q.target,
      COALESCE(q.priority, 0),
      q.query,
      t.asynchronous_finish AND _run_type NOT IN('EXECUTE_NOASYNC', 'EMPTY'),
      CASE
        WHEN _run_type = 'DOA' THEN true
        WHEN _run_type = 'EMPTY' THEN false
      END,
      CASE
        WHEN _run_type = 'DOA' THEN 'DOA'
        WHEN _run_type = 'EMPTY' THEN 'FINISHED'
      END::async.finish_status_t,
      CASE WHEN _run_type IN('DOA', 'EMPTY') THEN clock_timestamp() END,
      CASE WHEN _run_type IN('DOA', 'EMPTY') THEN clock_timestamp() END,
      _source,
      COALESCE(q.concurrency_pool, t.target),
      q.manual_timeout,
      COALESCE(q.track_yielded, t.concurrency_track_yielded, true)
    FROM
    (
      SELECT *
      FROM unnest(_tasks) WITH ORDINALITY
    ) q
    JOIN async.target t USING(target)
    ORDER BY ordinality
    RETURNING *
  )
  SELECT INTO
    _tasks_out,
    _pools_out
    array_agg(d.task_id),
    array_agg(DISTINCT concurrency_pool) FILTER (WHERE processed IS NULL)
  FROM data d;

  PERFORM async.set_concurrency_pool_tracker(_pools_out);

  IF _debug
  THEN
    RAISE NOTICE 'after tasks %', to_jsonb(_tasks_out);
  END IF;

  RETURN QUERY SELECT * FROM unnest(_tasks_out);

END;
$$ LANGUAGE PLPGSQL SECURITY DEFINER;

CREATE OR REPLACE FUNCTION async.push_task(
  _task async.task_push_t,
  _run_type async.task_run_type_t DEFAULT 'EXECUTE',
  _source TEXT DEFAULT 'manual push') RETURNS BIGINT AS
$$
  SELECT * FROM async.push_tasks(array[_task], _run_type, _source);
$$ LANGUAGE SQL;


CREATE OR REPLACE FUNCTION async.wait_for_latch() RETURNS VOID AS
$$
DECLARE
  _request_latch_id BIGINT;
  _timeout INTERVAL DEFAULT '5 minutes';
  _ready TIMESTAMPTZ;
  _start_time TIMESTAMPTZ;
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    PERFORM * FROM dblink(
      async.server(), 
      'SELECT 0 FROM async.wait_for_latch()') AS R(V INT);

    RETURN;
  END IF; 

  _start_time := clock_timestamp();

  SELECT INTO _request_latch_id v
  FROM dblink(
    (SELECT self_connection_string FROM async.control), 
    format(
      'INSERT INTO async.request_latch DEFAULT VALUES '
      'RETURNING request_latch_id')) AS R(V BIGINT);

  LOOP
    SELECT ready INTO _ready
    FROM async.request_latch WHERE request_latch_id = _request_latch_id;

    IF _ready IS NOT NULL 
    THEN 
      EXIT;
    END IF;

    IF clock_timestamp() - _start_time > _timeout
    THEN 
      EXIT;
    END IF;

    PERFORM pg_sleep(.000001);
  END LOOP;

  IF _ready IS NULL
  THEN
    RAISE EXCEPTION 'Unable to obtain client latch for latch id %',
      _request_latch_id;
  END IF;
END;  
$$ LANGUAGE PLPGSQL SECURITY DEFINER;


/* Tasks with no routine (NULL query).  Async never executes these; external
 * consumers fetch them and do the work.  Concurrency pool limits remain
 * enforced: only tasks the orchestrator has dispatched (RUNNING, at most the
 * pool size) can be fetched.
 *
 * On a normal target a fetched task is finished by the fetch (at most once
 * delivery).  On an asynchronous finish target it is YIELDED and must be
 * finished with async.finish() before its timeout, or it finishes as
 * TIMED_OUT.
 *
 * Any number of consumers may fetch from the same target concurrently; rows
 * are claimed with FOR UPDATE SKIP LOCKED.
 *
 * Neither call waits inside a statement: a statement that sleeps holds its
 * snapshot, which keeps vacuum from cleaning the task, worker and pool
 * tracker tables the orchestrator churns, slowing every orchestrator cycle.
 *
 *   async.get_tasks(target, limit)   claim up to limit tasks now; returns
 *                                    nothing if none are available
 *   CALL async.get_tasks_wait(target, limit, timeout, tasks)
 *                                    claim, waiting up to timeout; commits
 *                                    after every attempt (like async.tail()),
 *                                    so must be a top-level CALL, not inside
 *                                    a transaction block.  tasks is a JSONB
 *                                    array of the claimed tasks, or NULL.
 */

/* the earlier, waiting form */
DROP FUNCTION IF EXISTS async.get_tasks(TEXT, INT, INTERVAL);

CREATE OR REPLACE FUNCTION async.get_tasks(
  _target TEXT,
  _limit INT DEFAULT 1,
  task_id OUT BIGINT,
  priority OUT INT,
  times_up OUT TIMESTAMPTZ,
  task_data OUT JSONB) RETURNS SETOF RECORD AS
$$
BEGIN
  IF (SELECT client_only FROM async.client_control)
  THEN
    RETURN QUERY SELECT * FROM dblink(
      async.server(), 
      format(
        'SELECT * FROM async.get_tasks(%s, %s)',
        quote_literal($1),
        quote_literal($2))) AS R(
          task_id BIGINT,
          priority INT,
          times_up TIMESTAMPTZ,
          task_data JSONB);

    RETURN;
  END IF;

  RETURN QUERY SELECT * FROM async.get_tasks_internal(_target, _limit);
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE PROCEDURE async.get_tasks_wait(
  _target TEXT,
  _limit INT DEFAULT 1,
  _timeout INTERVAL DEFAULT '30 seconds',
  tasks INOUT JSONB DEFAULT NULL) AS
$$
DECLARE
  _started TIMESTAMPTZ := clock_timestamp();
BEGIN
  LOOP
    SELECT jsonb_agg(to_jsonb(g) ORDER BY g.priority, g.task_id) INTO tasks
    FROM async.get_tasks(_target, _limit) g;

    /* make the claim permanent and drop the snapshot before sleeping */
    COMMIT;

    EXIT WHEN tasks IS NOT NULL
      OR clock_timestamp() - _started >= _timeout;

    PERFORM pg_sleep(0.1);
  END LOOP;
END;
$$ LANGUAGE PLPGSQL;

CREATE OR REPLACE FUNCTION async.restart_task(
  _task_id BIGINT) RETURNS VOID AS
$$
DECLARE
  _pool TEXT;
BEGIN
  UPDATE async.task SET 
    processed = NULL,
    yielded = NULL,
    consumed = NULL,
    eligible_when = NULL,
    finish_status = NULL,
    source = 'async.restart_task',
    processing_error = NULL,
    tracked = false,
    times_up = NULL
  WHERE 
    task_id = _task_id
    AND processed IS NOT NULL
  RETURNING concurrency_pool INTO _pool;

  PERFORM async.set_concurrency_pool_tracker(array[_pool]);
END;
$$ LANGUAGE PLPGSQL;


END;
$code$;
/* Standard routines and structures for asynchronous processing.   Intended
 * to be standalone module.  More or less a glorified wrapper to dblink(), 
 * but facilitates background query processing to arbitrary targets.
 * 
 */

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

  light_maintenance_sleep INTERVAL DEFAULT '5 seconds'::INTERVAL,
  last_light_maintenance TIMESTAMPTZ,

  default_concurrency_pool_workers INT DEFAULT 4,

  /* called upon async start up */
  startup_routines TEXT[],

  /* called upon on async loop */
  loop_routines TEXT[],

  version TEXT DEFAULT '1.0',

  debug_log BOOL DEFAULT false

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


CREATE TABLE async.task_running PARTITION OF async.task FOR VALUES IN (NULL);
CREATE UNIQUE INDEX ON async.task_running(task_id);

CREATE TABLE async.task_complete PARTITION OF async.task DEFAULT;
CREATE UNIQUE INDEX ON async.task_complete(task_id);


/* supports fetching eligible tasks */
CREATE INDEX ON async.task_running(concurrency_pool, priority, entered) 
WHERE 
  async.task_execution_state(task_running) = 'READY'
  AND COALESCE(source, '') != 'async.finish';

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
    AND source IN ('async.finish', 'async.internal_query');
    
CREATE UNLOGGED TABLE async.worker
(
  slot INT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,

  target TEXT REFERENCES async.target,
  task_id INT,
  running_since TIMESTAMPTZ
);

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
);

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


CREATE TYPE async.routine_type_t AS ENUM
(
  'STARTUP',
  'LOOP'
);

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
      (SELECT self_connection_string FROM async.control),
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
  PERFORM async.log('DEBUG', 'Testing self_connection_string');
  PERFORM * FROM dblink(
    (SELECT self_connection_string FROM async.control),
    'SELECT 0') AS R(V INT);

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
    AND COALESCE(source, '') != 'async.finish'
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
        AND COALESCE(source, '') != 'async.finish'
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
  ON CONFLICT DO NOTHING;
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

  _tasks_ran JSONB DEFAULT '[]'::JSONB;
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
      FROM jsonb_array_elements(_tasks_ran) j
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
DROP FUNCTION IF EXISTS async.get_tasks_internal(TEXT, INT, INTERVAL);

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

  _reaping_status JSONB DEFAULT '[]'::JSONB;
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

  /* mark task complete! */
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
      yield_upon_finish = NULL
    FROM
    (
      SELECT 
        task_id,
        COALESCE(reap.status, _status) AS status,
        COALESCE(reap.error_message, _error_message) AS error_message
      FROM unnest(_task_ids) task_id
      LEFT JOIN 
      (
        SELECT
          (j->>'task_id')::BIGINT AS task_id,
          (j->>'status')::async.finish_status_t AS status,
          (j->>'error_message') AS error_message
        FROM jsonb_array_elements(_reaping_status) j 
      ) reap USING(task_id)
    ) q
    WHERE 
      t.task_id = q.task_id
      AND processed IS NULL
    RETURNING *
  )
  /* manage concurrency pool thread count. If finished, it will bet set false,
   * reducing the tracker.
   *
   * Yielded task will reduce tracker if configured to do so.  Deferred
   * tasks will reduce tracker.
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
      tracked
      AND (
        processed IS NOT NULL 
        OR (
          yielded IS NOT NULL
          AND NOT COALESCE(track_yielded, false)
        )
        OR finish_status = 'DEFERRED'
      )
    GROUP BY 1
  ) q
  WHERE p.concurrency_pool = q.concurrency_pool;

  _timer := async.timer('fi4', _timer);
  /* untrack deferred and yielded tasks set not to be tacked.  It's tricky
   * to do this without UPDATE RETURNING old/new, in the same statement that 
   * does the main update in a way that allows for updating the concurrency 
   * tracker, so we have to do it here.
   */
  UPDATE async.task_running t SET tracked = false
  WHERE 
    task_id = ANY(_task_ids)
    AND 
    (
      (
        yielded IS NOT NULL
        AND NOT COALESCE(track_yielded, false)
      )
      OR finish_status = 'DEFERRED'
    );


  _timer := async.timer('fi5', _timer);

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
   * on itself).  That request is an internal 'async.finish' task inserted in
   * the task's own transaction, so it only became visible when the query
   * completed, possibly after run_internal() looked earlier in this cycle.
   * Reaping such a task now would finish it as FINISHED and the request
   * (e.g. DEFERRED) would then be lost.  Leave it for run_internal(), which
   * runs first in the next cycle.  This is a separate statement so its
   * snapshot is taken after dblink_is_busy() saw the query complete, i.e.
   * after the task's commit.
   */
  SELECT INTO _task_ids array_agg(id)
  FROM unnest(_task_ids) id
  WHERE NOT EXISTS (
    SELECT 1 
    FROM async.task_running req  /* not "r": that is a RECORD variable here */
    WHERE 
      req.source = 'async.finish'
      AND async.task_execution_state(req) = 'READY'
      AND req.concurrency_pool = (SELECT self_target FROM async.control)
      AND req.task_data->'task_ids' @> to_jsonb(id));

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



CREATE OR REPLACE PROCEDURE async.maintenance(
  _did_work BOOL) AS
$$
DECLARE
  g async.control;
  _bad_pools TEXT[];
  _start TIMESTAMPTZ;

  cpt RECORD;
BEGIN 
  SELECT INTO g * FROM async.control;
  
  IF now() > g.last_heavy_maintenance + g.heavy_maintenance_sleep
    OR g.last_heavy_maintenance IS NULL
  THEN
    _start := clock_timestamp();

    PERFORM async.log('Performing heavy maintenance');
    COMMIT;

    UPDATE async.control SET last_heavy_maintenance = clock_timestamp();

    DELETE FROM async.task WHERE processed <= clock_timestamp() 
      - g.task_keep_duration;

    PERFORM async.log(format(
      'Performed heavy maintenance in %s seconds',
      round(extract('epoch' from clock_timestamp() - _start), 2)));    

    _did_work := true;
  END IF;

  IF 
    (now() > g.last_light_maintenance + g.light_maintenance_sleep AND _did_work)
    OR g.last_light_maintenance IS NULL
  THEN
    _start := clock_timestamp();

    PERFORM async.log('DEBUG', 'Performing light maintenance');

    COMMIT;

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

    FOR cpt IN SELECT * FROM async.concurrency_pool_tracker 
      WHERE 
        workers < 0
        OR 
        (
          workers = 0
          AND concurrency_pool NOT IN (SELECT target FROM async.target)
        )
    LOOP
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
  END IF;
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
  

CREATE OR REPLACE VIEW async.v_run_internal AS
  SELECT 
    array_agg(task_id) AS task_ids, 
    status,
    error_message,
    duration,
    array_agg(deferred_task_id) AS deferred_task_ids
  FROM 
  (
    SELECT 
      deferred_task_id,
      status,
      error_message,
      duration,
      unnest(task_ids) AS task_id
    FROM
    (
      SELECT 
        t.task_id AS deferred_task_id,
        d.*
      FROM async.task_running t
      CROSS JOIN LATERAL
      (
        SELECT * 
        FROM jsonb_to_record(task_data) AS R(
          task_ids BIGINT[],
          status async.finish_status_t,
          error_message TEXT,
          duration INTERVAL)
      ) d                 
      WHERE 
        async.task_execution_state(t) = 'READY'
        AND t.concurrency_pool = (SELECT self_target FROM async.control)
        AND source = 'async.finish'
    ) q
  )
  GROUP BY 2, 3, 4;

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
  _first BOOL DEFAULT true;
BEGIN
  did_stuff := false;

  /* optimized path for bulk task finish */
  FOR r IN SELECT * FROM async.v_run_internal
  LOOP
    IF _first
    THEN
      timer := async.timer('in1', timer);
      _first := false;
    END IF;

    UPDATE async.task SET 
      consumed = now(),
      processed = now()
    WHERE 
      task_id = any(r.deferred_task_ids)
      AND processed IS NULL;

    PERFORM async.finish_internal(
      r.task_ids, 
      r.status,
      'async.run_internal',
      r.error_message,
      r.duration::INTERVAL);

    did_stuff := true;
  END LOOP;

  IF _first
  THEN
    timer := async.timer('in1', timer);
  ELSE
    _first := true;
  END IF;  

  timer := async.timer('in2', timer);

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

CREATE OR REPLACE PROCEDURE async.acquire_mutex(
  _lock_id INT,
  _force BOOL DEFAULT FALSE,
  acquired INOUT BOOL DEFAULT FALSE) AS
$$
DECLARE
  _acquired BOOL;
  _pid INT;
BEGIN
  IF NOT pg_try_advisory_lock(_lock_id)
  THEN
    IF NOT _force 
    THEN
      acquired := false;
      RETURN;
    END IF;

    /* force enabled flag false to kindly ask other process to halt */
    UPDATE async.control SET enabled = false;
    COMMIT;

    SELECT INTO _pid pid FROM pg_locks 
    WHERE 
      granted 
      AND locktype = 'advisory'
      AND (objid, classid) = (0, 0);

    IF _pid IS NULL
    THEN
      PERFORM async.log(
        'ERROR', 
        'Unable to acquire lock with no controlling pid...try again?');
    END IF;

    IF _pid IS DISTINCT FROM (SELECT pid FROM async.control)
    THEN
      PERFORM async.log(
        'WARNING',
        format(
          'Lock owning pid %s does not match expected pid %s',
          _pid,
          (SELECT pid FROM async.control)));
    END IF;

    PERFORM async.log(format('Force acquiring over main process %s', _pid));
    PERFORM pg_terminate_backend(_pid);

    FOR x IN 1..5
    LOOP
      acquired := pg_try_advisory_lock(0);

      IF acquired 
      THEN
        /* force enabled flag false to kindly ask other process to halt */
        UPDATE async.control SET enabled = true;

        PERFORM async.log('Lock forcefully acquired');
        acquired := true;
        RETURN;
      END IF;

      PERFORM async.log(format('Waiting on pid %s to release lock', _pid));
      PERFORM pg_sleep(1.0);
    END LOOP;

    IF NOT acquired
    THEN
      PERFORM async.log('ERROR', 'Unable to acquire lock...try again later?');
    END IF;
  END IF;

  acquired := true;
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
  _stats_output_frequency INTERVAL DEFAULT '1 second';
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
  PERFORM async.log('Initializing asynchronous query processor');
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

  /* install internal target to self for running queries passed through task */
  INSERT INTO async.target VALUES(
    g.self_target,
    g.self_concurrency,
    COALESCE(
      g.self_connection_string,
      format(
        'host=localhost user=%s dbname=%s',
        current_user,
        current_database())),
    false,
    NULL,
    false)
  ON CONFLICT DO NOTHING;

  /* create special SELF target for tasks pushed to orchestrator from self  */
  INSERT INTO async.target VALUES(
   'SELF',
    g.self_concurrency,
    COALESCE(
      g.self_connection_string,
      format(
        'host=localhost user=%s dbname=%s',
        current_user,
        current_database())),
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





DO
$code$
BEGIN

BEGIN
  PERFORM 1 FROM async.control LIMIT 0;
EXCEPTION WHEN undefined_table THEN
  RAISE EXCEPTION 'Async server library incorrectly installed';
  RETURN;
END;

/* Views and functions to support flow administration from UI */

CREATE OR REPLACE FUNCTION async.interval_pretty(i INTERVAL) RETURNS TEXT AS
$$
  SELECT
    CASE
      WHEN d > 0 THEN format('%sd %sh %sm %ss', d, h, m, round(s, 0))
      WHEN h > 0 THEN format('%sh %sm %ss', h, m, round(s, 0))
      WHEN m > 0 THEN format('%sm %ss', m, round(s, 0))
      WHEN s < 0.0001 THEN format('%ss', round(s, 1))
      WHEN s < 0.001 THEN format('%ss', round(s, 4))
      WHEN s < 0.01 THEN format('%ss', round(s, 3))
      WHEN s < 0.1 THEN format('%ss', round(s, 2))
      ELSE format('%ss', round(s, 1))
    END
  FROM
  (
    SELECT
      extract('days' FROM i) d,
      extract('hours' FROM i) h,
      extract('minutes' FROM i) m,
      extract('seconds' FROM i)::numeric s
  ) q
/* IMMUTABLE matters: a volatile function in a view's select list stops the
 * planner from flattening the view, so e.g. ORDER BY task_id LIMIT n over a
 * view of async.task sorts the whole table instead of using the index.
 */
$$ LANGUAGE SQL IMMUTABLE STRICT;

/* Parse the orchestrator's timing log line into {label: microseconds}.
 * Handles the per-segment format written by async.log_timer()
 *   'tasks/sec: N timing (us) in1: N in2: N ... rt: N'
 * as well as the older 'total: N non work: N reap: N ...' format.  Values
 * that overflowed the column are logged as asterisks and count as 10s.
 * (No lazy quantifiers: in Postgres they make the whole regex non-greedy.)
 */
CREATE OR REPLACE FUNCTION async.parse_timing(_message TEXT) RETURNS JSONB AS
$$
  SELECT jsonb_object_agg(
    m[1],
    CASE WHEN m[2] LIKE '*%' THEN 10000000 ELSE m[2]::BIGINT END)
  FROM regexp_matches(
    substring(_message FROM 'timing \(us\)(.*)$'),
    '([a-z][a-z0-9]*(?: [a-z][a-z0-9]*)*):\s+([0-9]+|\*+)',
    'g') m;
$$ LANGUAGE SQL IMMUTABLE STRICT;

/* sum of the named segments, as an interval (NULL if none are present) */
CREATE OR REPLACE FUNCTION async.timing_sum(
  _timing JSONB,
  _labels TEXT[]) RETURNS INTERVAL AS
$$
  SELECT make_interval(secs => sum((_timing->>l)::BIGINT) / 1000000.0)
  FROM unnest(_labels) l
  WHERE _timing ? l
  HAVING count(*) > 0;
$$ LANGUAGE SQL IMMUTABLE;

CREATE OR REPLACE FUNCTION async.worker_info(
  worker_info OUT JSONB) RETURNS JSONB AS
$$
BEGIN
  SELECT jsonb_agg(q) INTO worker_info
  FROM
  (
    SELECT 
      slot,
      w.target,
      task_id,
      running_since,
      query, 
      priority
    FROM async.worker w
    LEFT JOIN async.task t USING(task_id)
    ORDER BY slot
  ) q;  
END;
$$ LANGUAGE PLPGSQL;



CREATE OR REPLACE VIEW async.v_worker_info AS
  SELECT 
    slot,
    w.target,
    task_id,
    running_since,
    query, 
    priority,
    concurrency_pool
  FROM async.worker w
  LEFT JOIN async.task t USING(task_id)
  LEFT JOIN async.concurrency_pool cp USING(concurrency_pool)
  ORDER BY slot;

CREATE OR REPLACE VIEW async.v_concurrency_pool_info AS
  SELECT 
    cp.concurrency_pool,
    COALESCE(cpt.workers, 0) AS workers,
    cp.max_workers,
    t.task_id,
    t.query,
    t.consumed
  FROM async.concurrency_pool cp
  LEFT JOIN async.concurrency_pool_tracker cpt USING(concurrency_pool)
  LEFT JOIN async.task t ON 
    cpt.concurrency_pool = t.concurrency_pool
    AND t.consumed IS NOT NULL
    AND t.processed IS NULL
  ORDER BY lower(cp.concurrency_pool); 


CREATE OR REPLACE VIEW async.v_server_info AS
  SELECT
    CASE WHEN server_pid = observed_pid THEN server_pid END AS server_pid,
    CASE WHEN server_pid = observed_pid THEN now() - running_since END 
      AS uptime,
    last_message,
    CASE 
      WHEN NOT enabled AND observed_pid IS NULL THEN 'disabled'
      WHEN last_message LIKE 'Initializing asynchronous query processor%'
        THEN format(
          'starting up for %s',
          async.interval_pretty(now() - running_since))
      WHEN server_pid IS NULL THEN 'never started'
      WHEN server_pid IS DISTINCT FROM observed_pid 
        AND lock_pid IS NOT NULL THEN 'Not running (locked in console?)'
      WHEN server_pid IS DISTINCT FROM observed_pid THEN 'Not running'
      WHEN paused THEN 'paused'
      WHEN last_message = 'Performing heavy maintenance'
        THEN format(
          'In heavy maintenance for %s', 
          async.interval_pretty(now() - last_message_time))
      WHEN last_message = 'Performing light maintenance'
        THEN format(
          'In light maintenance for %s', 
          async.interval_pretty(now() - last_message_time))        
      WHEN last_message LIKE 'Nothing to do%' THEN 'idle'
      WHEN last_message LIKE 'Initialization of query processor complete%' 
        THEN 'idle'
      WHEN now() - last_message_time > '1 minute' THEN 'stuck'
      WHEN loop_time > '5 seconds'  THEN 'running (critical)'
      WHEN loop_time > '1 second'  THEN 'running (overloaded)'
      WHEN loop_time > '.5 seconds'  THEN 'running (busy)'
      WHEN loop_time > '.1 seconds'  THEN 'running (moderate load)'
      WHEN loop_time <= '.1 seconds'  THEN 'running (healthy)'
      ELSE 
        format(
          'starting up for %s',
          async.interval_pretty(now() - running_since))
    END AS server_status,
    async.interval_pretty(loop_time) AS loop_time,
    async.interval_pretty(reap_time) AS reap_time,
    async.interval_pretty(internal_time) AS internal_time,
    async.interval_pretty(run_time) AS run_time,
    async.interval_pretty(routine_time) AS routine_time,
    async.interval_pretty(since_commit_time) AS since_commit_time,
    w.*,
    p.*,
    r.*
  FROM
  (
    SELECT 
      l1.message AS last_message,
      l1.happened AS last_message_time,
      running_since,
      /* 'total' when logged, otherwise the sum of all segments */
      COALESCE(
        async.timing_sum(l2.timing, array['total']),
        make_interval(secs => (
          SELECT sum(v::BIGINT) FROM jsonb_each_text(l2.timing) e(k, v))
          / 1000000.0)) AS loop_time,
      async.timing_sum(l2.timing,
        CASE WHEN l2.timing ? 'reap' THEN array['reap']
          ELSE array['tmo', 'cnl', 'rp', 'fit', 'fi2', 'fi3', 'fi4', 'fi5'] END)
        AS reap_time,
      async.timing_sum(l2.timing,
        CASE WHEN l2.timing ? 'internal' THEN array['internal']
          ELSE array['in1', 'in2', 'in3'] END)
        AS internal_time,
      async.timing_sum(l2.timing,
        CASE WHEN l2.timing ? 'run' THEN array['run']
          ELSE array['asn', 'alr', 'trk'] END)
        AS run_time,
      async.timing_sum(l2.timing, array['routine', 'rt']) AS routine_time,
      async.timing_sum(l2.timing, array['non work']) AS since_commit_time,
      c.pid AS server_pid,      
      s.pid AS observed_pid,
      enabled,
      paused,
      lk.pid AS lock_pid
    FROM async.control c
    LEFT JOIN pg_stat_activity s ON 
      s.query ILIKE '%call async.main(%'
      AND s.pid != pg_backend_pid()
      AND state != 'idle'
      AND datname = current_database()
    LEFT JOIN pg_locks lk ON 
      locktype = 'advisory'
      AND objid = c.advisory_mutex_id
      AND granted
      AND database = 
        (SELECT oid FROM pg_database WHERE datname = current_database())
    LEFT JOIN
    (
      SELECT * FROM async.server_log ORDER BY 1 DESC LIMIT 1
    ) l1 ON true
    LEFT JOIN
    (
      SELECT *, async.parse_timing(message) AS timing
      FROM async.server_log 
      WHERE message LIKE 'tasks/sec:%' OR message LIKE 'timing: %'
      ORDER BY 1 DESC LIMIT 1
    ) l2 ON true    
  )
  LEFT JOIN
  (
    SELECT
      COUNT(*) AS workers,
      COUNT(*) FILTER (WHERE task_id IS NOT NULL) AS running_workers,
      async.interval_pretty(max(now() - running_since))
        AS longest_running_worker
    FROM async.worker
  ) w ON true
  LEFT JOIN
  (
    SELECT
      COALESCE(COUNT(*), 0) AS concurrency_pools,
      COALESCE(COUNT(*) FILTER (WHERE workers = 0), 0) AS idle_pools,
      COALESCE(COUNT(*) FILTER (WHERE workers > 0 AND workers < max_workers), 0) 
        AS running_pools,
      COALESCE(COUNT(*) FILTER (WHERE workers = max_workers), 0) AS full_pools,
      COALESCE(sum(workers), 0) AS tracked_running_tasks
    FROM async.concurrency_pool_tracker
  ) p ON true
  LEFT JOIN
  (
    WITH running AS
    (
      SELECT * 
      FROM async.task
      WHERE 
        processed IS NULL
        AND concurrency_pool IS NOT NULL      
    )
    SELECT
      a.*,
      r.task_id AS longest_running_task_id,
      r.query AS longest_running_task_query,
      longest_running_task_duration
    FROM
    (
      SELECT 
        COALESCE(COUNT(*), 0) AS unfinished_tasks,
        COALESCE(COUNT(*) FILTER (
          WHERE 
            r.consumed IS NULL
            AND r.yielded IS NULL), 0) AS pending_tasks,
        COALESCE(COUNT(*) FILTER (
          WHERE r.yielded IS NOT NULL), 0) AS yielded_tasks,
        COALESCE(COUNT(*) FILTER (
          WHERE r.consumed IS NOT NULL AND r.yielded IS NULL), 0)
          AS running_tasks,
        async.interval_pretty(max(now() - r.entered) FILTER(
          WHERE 
            r.consumed IS NULL
            AND r.yielded IS NULL))
          AS longest_pending_task_duration      
      FROM running r
    ) a
    LEFT JOIN
    (
      SELECT 
        r.*,
        async.interval_pretty(now() - r.consumed) 
          AS longest_running_task_duration
      FROM running r
      WHERE 
        consumed IS NOT NULL
        AND yielded IS NULL
      ORDER BY consumed
      LIMIT 1
    ) r ON true
  ) r ON true;

CREATE OR REPLACE FUNCTION async.tail_once(
  _server_log_id BIGINT DEFAULT NULL,
  _grep TEXT DEFAULT NULL,
  _limit INT DEFAULT 1000) RETURNS SETOF async.server_log AS
$$
DECLARE
  l async.server_log;
  _pre_fetch_rows INT DEFAULT 100;
BEGIN
  _server_log_id := COALESCE(
    _server_log_id, 
    (
      SELECT min(server_log)
      FROM
      (
        SELECT server_log 
        FROM async.server_log
        ORDER BY server_log DESC
        LIMIT _pre_fetch_rows
      ) q
    ));

  RETURN QUERY SELECT * 
    FROM async.server_log 
    WHERE 
      server_log > _server_log_id
      AND (_grep IS NULL OR message LIKE '%' || _grep || '%')
    ORDER BY server_log LIMIT _limit;  
END;
$$ LANGUAGE PLPGSQL;


CREATE OR REPLACE PROCEDURE async.tail(
  _grep TEXT DEFAULT NULL,
  _limit INT DEFAULT 1000) AS
$$
DECLARE
  l RECORD;
  _server_log_id BIGINT;
  _found BOOL;
BEGIN
  LOOP
    FOR l IN 
      SELECT * 
      FROM async.tail_once(_server_log_id, _grep, _limit)
    LOOP
      _found := true;
      RAISE NOTICE '[% - %]: %', l.happened::TIMESTAMPTZ(2), l.server_log, l.message;

      _server_log_id := l.server_log;
    END LOOP;

    IF NOT _found 
    THEN
      PERFORM pg_sleep(.1);
    END IF;

    COMMIT;

    _found := false;
  END LOOP;
END;
$$ LANGUAGE PLPGSQL;

END;
$code$;

