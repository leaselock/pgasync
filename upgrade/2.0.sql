/* async 2.0
 *   - async.get_tasks() / async.get_tasks_internal() no longer wait inside the
 *     call (waiting held a snapshot open; see async.get_tasks_wait()), and
 *     the old (TEXT, INT, INTERVAL) signatures are dropped
 *   - async.control.light_maintenance_sleep defaults to 5 seconds (was 1
 *     minute); the configured value isn't changed
 *   - async.control.synchronous_commit: the orchestrator's commit durability.
 *     Existing installs get NULL (keep the inherited setting); new installs
 *     default to 'off'
 *
 * Skips itself on a fresh install (the scripts create the latest schema) and
 * on installs already at 2.0 or later.  Plain DDL/DML only: this runs before
 * async.sql, so library functions may be old versions.
 */
DO
$upgrade$
BEGIN
  IF to_regclass('async.client_control') IS NULL
  THEN
    RETURN;  /* fresh install */
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.client_control), 1) < 2
  THEN
    RAISE NOTICE 'async: upgrading client to 2.0';

    DROP FUNCTION IF EXISTS async.get_tasks(TEXT, INT, INTERVAL);

    UPDATE async.client_control SET version = '2.0';
  END IF;

  /* server installs only.  Two IFs: plpgsql prepares a whole expression, so
   * "AND (SELECT ... FROM async.control)" fails on a client install
   */
  IF to_regclass('async.control') IS NULL
  THEN
    RETURN;
  END IF;

  IF COALESCE((SELECT split_part(version, '.', 1)::INT FROM async.control), 1) < 2
  THEN
    RAISE NOTICE 'async: upgrading server to 2.0';

    DROP FUNCTION IF EXISTS async.get_tasks_internal(TEXT, INT, INTERVAL);

    /* the column default only: the configured value is local configuration
     * and is left as it is
     */
    ALTER TABLE async.control
      ALTER COLUMN light_maintenance_sleep SET DEFAULT '5 seconds'::INTERVAL;

    /* added without a default first, so the existing install keeps inheriting
     * its current setting (NULL); new installs default to 'off'
     */
    ALTER TABLE async.control ADD COLUMN IF NOT EXISTS synchronous_commit TEXT
      CHECK (synchronous_commit IN ('on', 'off', 'local', 'remote_write', 'remote_apply'));
    ALTER TABLE async.control ALTER COLUMN synchronous_commit SET DEFAULT 'off';

    UPDATE async.control SET version = '2.0';
  END IF;
END;
$upgrade$;
