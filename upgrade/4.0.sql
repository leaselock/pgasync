/* async 4.0
 *   - vacuum_truncate off on async.task_running, async.worker and
 *     async.concurrency_pool_tracker: vacuum's truncation of these hot
 *     tables took exclusive locks the orchestrator waited on
 *   - async.control.light_maintenance_sleep defaults to 2 seconds (was 5);
 *     the configured value isn't changed
 *   - the client part has no schema changes; it moves to 4.0 with the
 *     server (they share one version)
 *
 * Skips itself on a fresh install (the scripts create the latest schema) and
 * on installs already at 4.0 or later.  Plain DDL/DML only: this runs before
 * async.sql, so library functions may be old versions.
 */
DO
$upgrade$
BEGIN
  IF to_regclass('async.client_control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.client_control), 1) < 4
  THEN
    RAISE NOTICE 'async: upgrading client to 4.0';
    UPDATE async.client_control SET version = '4.0';
  END IF;

  /* server installs only.  Two IFs: plpgsql prepares a whole expression, so
   * "AND (SELECT ... FROM async.control)" fails on a client install
   */
  IF to_regclass('async.control') IS NULL
  THEN
    RETURN;
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.control), 1) < 4
  THEN
    RAISE NOTICE 'async: upgrading server to 4.0';

    /* each takes an exclusive lock on a hot table: run the upgrade with the
     * orchestrator stopped */
    ALTER TABLE async.task_running SET (vacuum_truncate = off);
    ALTER TABLE async.worker SET (vacuum_truncate = off);
    ALTER TABLE async.concurrency_pool_tracker SET (vacuum_truncate = off);

    /* the column default only: the configured value is local configuration
     * and is left as it is
     */
    ALTER TABLE async.control
      ALTER COLUMN light_maintenance_sleep SET DEFAULT '2 seconds'::INTERVAL;

    UPDATE async.control SET version = '4.0';
  END IF;
END;
$upgrade$;
