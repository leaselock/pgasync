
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
    r.*,
    x.*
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
          ELSE array['tmo', 'cnl', 'rp', 'fit', 'fi2', 'fi3', 'fi4'] END)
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
    /* Counted without reading all of task_running: with a large backlog
     * every status read was a full scan (async 4.0).  Pending tasks come
     * from the index async fetches them with, up to 100001 ("100,000+");
     * started tasks (running or yielded) are few, and read once.
     */
    WITH started AS MATERIALIZED
    (
      SELECT t.task_id, t.query, t.consumed, t.yielded
      FROM async.task_running t
      WHERE
        (t.consumed IS NOT NULL OR t.yielded IS NOT NULL)
        AND t.concurrency_pool IS NOT NULL
    )
    SELECT
      q.pending_tasks + s.yielded_tasks + s.running_tasks AS unfinished_tasks,
      q.pending_tasks,
      s.yielded_tasks,
      s.running_tasks,
      (
        SELECT async.interval_pretty(now() - t.entered)
        FROM async.task_running t
        WHERE
          async.task_execution_state(t) = 'READY'
          AND t.concurrency_pool IS NOT NULL
        ORDER BY t.task_id
        LIMIT 1
      ) AS longest_pending_task_duration,
      r.task_id AS longest_running_task_id,
      r.query AS longest_running_task_query,
      r.longest_running_task_duration
    FROM
    (
      SELECT count(*) AS pending_tasks
      FROM
      (
        SELECT 1
        FROM async.task_running t
        WHERE
          async.task_execution_state(t) = 'READY'
          AND COALESCE(t.source, '') != 'async.finish'
          AND t.concurrency_pool IS NOT NULL
        LIMIT 100001
      ) x
    ) q
    CROSS JOIN
    (
      SELECT
        count(*) FILTER (WHERE yielded IS NOT NULL) AS yielded_tasks,
        count(*) FILTER (WHERE yielded IS NULL) AS running_tasks
      FROM started
    ) s
    LEFT JOIN
    (
      SELECT
        st.task_id,
        st.query,
        async.interval_pretty(now() - st.consumed)
          AS longest_running_task_duration
      FROM started st
      WHERE st.consumed IS NOT NULL AND st.yielded IS NULL
      ORDER BY st.consumed
      LIMIT 1
    ) r ON true
  ) r ON true
  LEFT JOIN
  (
    /* The oldest snapshot in this database: while a transaction (or one
     * long statement) holds it, vacuum can't remove the dead rows the
     * orchestrator leaves, and every cycle slows down, worst on its small,
     * busy tables.  A session, or a prepared transaction, which holds
     * vacuum back the same way.  The reader's own query isn't counted.
     */
    SELECT
      o.kind AS oldest_snapshot_kind,
      now() - o.since AS oldest_snapshot_age,
      o.pid AS oldest_snapshot_pid,
      o.who AS oldest_snapshot_user,
      o.what AS oldest_snapshot_query
    FROM
    (
      SELECT
        'session'::TEXT AS kind,
        a.xact_start AS since,
        a.pid,
        a.usename::TEXT AS who,
        left(a.query, 200) AS what,
        age(a.backend_xmin) AS xid_age
      FROM pg_stat_activity a
      WHERE
        a.datname = current_database()
        AND a.backend_xmin IS NOT NULL
        AND a.pid != pg_backend_pid()
      UNION ALL
      SELECT
        'prepared transaction',
        pt.prepared,
        NULL,
        pt.owner::TEXT,
        pt.gid,
        age(pt.transaction)
      FROM pg_prepared_xacts pt
      WHERE pt.database = current_database()
    ) o
    ORDER BY o.xid_age DESC
    LIMIT 1
  ) x ON true;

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

