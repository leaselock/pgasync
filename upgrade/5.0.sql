/* async 5.0
 *   - finish messages: async.finish() called from outside the orchestrator
 *     records its request in async.finish_message_0 / _1 instead of pushing
 *     an internal 'async.finish' task (see the tables in async_server.sql);
 *     async.finish_cursor saves where the orchestrator had read up to
 *   - finish requests still queued as 'async.finish' tasks are converted
 *     into finish messages and marked processed
 *   - async.v_run_internal, which read them, is dropped
 *   - two partial indexes on async.task_running lose their 'async.finish'
 *     exclusions (no finish requests are queued as tasks any more)
 *   - the client part has no schema changes; it moves to 5.0 with the
 *     server (they share one version)
 *
 * Skips itself on a fresh install (the scripts create the latest schema) and
 * on installs already at 5.0 or later.  Plain DDL/DML only: this runs before
 * async.sql, so library functions may be old versions.  Run it with the
 * orchestrator stopped.
 */
DO
$upgrade$
BEGIN
  IF to_regclass('async.client_control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.client_control), 1) < 5
  THEN
    RAISE NOTICE 'async: upgrading client to 5.0';
    UPDATE async.client_control SET version = '5.0';
  END IF;

  /* server installs only.  Two IFs: plpgsql prepares a whole expression, so
   * "AND (SELECT ... FROM async.control)" fails on a client install
   */
  IF to_regclass('async.control') IS NULL
  THEN
    RETURN;
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.control), 1) < 5
  THEN
    RAISE NOTICE 'async: upgrading server to 5.0';

    /* as in async_server.sql */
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

    CREATE TABLE async.finish_cursor
    (
      snapshot PG_SNAPSHOT
    );

    CREATE UNIQUE INDEX finish_cursor_one_row
      ON async.finish_cursor((1));

    INSERT INTO async.finish_cursor VALUES (NULL);

    /* Finish requests still queued as tasks become messages.  The saved read
     * position starts out NULL, so the orchestrator applies everything in
     * the tables when it next starts, these included.
     */
    INSERT INTO async.finish_message_0(task_id, status, error_message, duration)
    SELECT unnest(d.task_ids), d.status, d.error_message, d.duration
    FROM async.task_running t
    CROSS JOIN LATERAL jsonb_to_record(t.task_data) AS d(
      task_ids BIGINT[],
      status async.finish_status_t,
      error_message TEXT,
      duration INTERVAL)
    WHERE
      t.source = 'async.finish'
      AND t.processed IS NULL
    ORDER BY t.task_id;

    UPDATE async.task SET
      consumed = COALESCE(consumed, now()),
      processed = now()
    WHERE
      source = 'async.finish'
      AND processed IS NULL;

    DROP VIEW IF EXISTS async.v_run_internal;

    /* the partial indexes without their 'async.finish' exclusions, under
     * the names a fresh install gives them
     */
    DROP INDEX async.task_running_concurrency_pool_priority_entered_idx;

    CREATE INDEX task_running_concurrency_pool_priority_entered_idx
      ON async.task_running(concurrency_pool, priority, entered)
      WHERE async.task_execution_state(task_running) = 'READY';

    DROP INDEX async.task_running_source_idx;

    CREATE INDEX task_running_source_idx
      ON async.task_running(source)
      WHERE
        async.task_execution_state(task_running) = 'READY'
        AND source = 'async.internal_query';

    UPDATE async.control SET version = '5.0';
  END IF;
END;
$upgrade$;
