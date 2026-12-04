/* Refuses to load over an existing install that still needs its upgrade
 * file: async_upgrade.sql must be loaded before async.sql (see "Upgrading" in
 * README.md).  _major is this file's major version; keep it equal to the
 * version stamp at the end of the file (dist/build.sh checks).
 */
DO
$version_check$
DECLARE
  _major INT := 5;
  _installed TEXT;
BEGIN
  IF to_regclass('async.client_control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  SELECT version INTO _installed FROM async.client_control;

  IF COALESCE(split_part(_installed, '.', 1)::INT, 1) < _major
  THEN
    RAISE EXCEPTION 'async % is installed: load async_upgrade.sql before async.sql to upgrade it to %.x',
      COALESCE(_installed, '1.0'), _major;
  END IF;
END;
$version_check$;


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

  /* client databases check the server's version once per session, on the
   * first call that forwards to it
   */
  IF current_setting('async.server_version_checked', true) IS DISTINCT FROM 'on'
    AND (SELECT client_only FROM async.client_control)
    AND COALESCE(_new_connection_string, '') != ''
  THEN
    PERFORM async.check_server_version(_new_connection_string);
  END IF;
END;
$$ LANGUAGE PLPGSQL;


/* Compares this client's async version with the server's (over dblink).
 * A different major version raises an error: the client and server parts
 * of one major release are made to work together, other combinations are
 * not.  A different minor version is a warning.  If the server can't be
 * asked (for example the role can't read async.control), this warns and
 * lets the call go ahead, so the check never takes a working client down.
 * Runs once per session (async.server_version_checked).
 */
CREATE OR REPLACE FUNCTION async.check_server_version(
  _connection_string TEXT) RETURNS VOID AS
$$
DECLARE
  _client TEXT := (SELECT version FROM async.client_control);
  _server TEXT;
BEGIN
  BEGIN
    SELECT v INTO _server
    FROM dblink(_connection_string, 'SELECT version FROM async.control') AS r(v TEXT);
  EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'async: could not check the server''s version: %', SQLERRM;
    PERFORM set_config('async.server_version_checked', 'on', false);
    RETURN;
  END;

  IF split_part(COALESCE(_server, '1.0'), '.', 1)
    IS DISTINCT FROM split_part(_client, '.', 1)
  THEN
    RAISE EXCEPTION 'async client % cannot use async server %: client and server must be on the same major version (upgrade the server first)',
      _client, COALESCE(_server, '1.0');
  END IF;

  IF _server IS DISTINCT FROM _client
  THEN
    RAISE WARNING 'async client % is using async server %', _client, _server;
  END IF;

  PERFORM set_config('async.server_version_checked', 'on', false);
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
    default_concurrency_pool_workers = COALESCE(t.default_concurrency_pool_workers, c.default_concurrency_pool_workers),
    /* null is meaningful here (inherit the server setting), so only a key
     * that's present changes it
     */
    synchronous_commit = CASE
      WHEN _configuration->'control' ? 'synchronous_commit' THEN t.synchronous_commit
      ELSE c.synchronous_commit
    END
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

  /* forge target for async maintenance (never with a NULL connection
   * string: dblink would quietly do nothing with it)
   */
  INSERT INTO tmp_target SELECT
    self_target,
    self_concurrency,
    async.self_connection_string(),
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
  /* otherwise leave a finish message for the orchestrator, in this hour's
   * table (see async.finish_message_0 in async_server.sql).  The hour is
   * counted from the epoch, so sessions in every time zone agree on it.  Two
   * static INSERTs rather than one dynamic one, so each keeps its cached
   * plan and locks only its own table.
   */
  ELSIF floor(extract(epoch FROM now()) / 3600)::BIGINT % 2 = 0
  THEN
    INSERT INTO async.finish_message_0(task_id, status, error_message, duration)
    SELECT unnest(_task_ids), _status, _error_message, _duration;
  ELSE
    INSERT INTO async.finish_message_1(task_id, status, error_message, duration)
    SELECT unnest(_task_ids), _status, _error_message, _duration;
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
    async.self_connection_string(),
    format(
      'INSERT INTO async.request_latch DEFAULT VALUES '
      'RETURNING request_latch_id')) AS R(V BIGINT);

  /* no latch, nothing to wait for: fail now rather than spin out the
   * timeout holding this transaction's locks
   */
  IF _request_latch_id IS NULL
  THEN
    RAISE EXCEPTION 'Unable to create a request latch: no connection to self';
  END IF;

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


/* the installed client version: keep this the last statement in the file.
 * dist/build.sh reads the version from this line, and async_server.sql must
 * stamp the same one.  Schema changes for existing installs are in
 * upgrade/<major>.0.sql, loaded through async_upgrade.sql before this file
 * (see "Upgrading" in README.md).
 */
UPDATE async.client_control SET version = '5.0';
