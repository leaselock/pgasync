/* async 3.0
 *   - finished / failed task counts per minute: async.task_minute and
 *     async.task_count_state, maintained by the orchestrator (see
 *     async.count_tasks())
 *   - the client part has no schema changes; it moves to 3.0 with the
 *     server (they share one version)
 *
 * Skips itself on a fresh install (the scripts create the latest schema) and
 * on installs already at 3.0 or later.  Plain DDL/DML only: this runs before
 * async.sql, so library functions may be old versions.
 */
DO
$upgrade$
BEGIN
  IF to_regclass('async.client_control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.client_control), 1) < 3
  THEN
    RAISE NOTICE 'async: upgrading client to 3.0';
    UPDATE async.client_control SET version = '3.0';
  END IF;

  /* server installs only.  Two IFs: plpgsql prepares a whole expression, so
   * "AND (SELECT ... FROM async.control)" fails on a client install
   */
  IF to_regclass('async.control') IS NULL
  THEN
    RETURN;
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.control), 1) < 3
  THEN
    RAISE NOTICE 'async: upgrading server to 3.0';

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

    /* counting starts at the newest task, not the history */
    INSERT INTO async.task_count_state(hi)
    SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END
    FROM async.task_task_id_seq;

    UPDATE async.control SET version = '3.0';
  END IF;
END;
$upgrade$;
