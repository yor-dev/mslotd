CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    parent_job_id INTEGER,
    step_id INTEGER,
    held INTEGER NOT NULL DEFAULT 0,
    priority INTEGER NOT NULL DEFAULT 0,
    saved_priority INTEGER,
    submit_seq INTEGER NOT NULL DEFAULT 0,
    nice INTEGER NOT NULL DEFAULT 0,
    name TEXT NOT NULL,
    user_name TEXT NOT NULL DEFAULT 'unknown',
    state TEXT NOT NULL,
    partition TEXT NOT NULL DEFAULT 'gpu',
    command TEXT NOT NULL,
    cwd TEXT NOT NULL,
    requested_cpus INTEGER NOT NULL,
    requested_tasks INTEGER NOT NULL DEFAULT 1,
    requested_memory_mb INTEGER NOT NULL,
    requested_gpus INTEGER NOT NULL DEFAULT 0,
    requested_shards INTEGER NOT NULL DEFAULT 0,
    allocation_only INTEGER NOT NULL DEFAULT 0,
    reserved INTEGER NOT NULL DEFAULT 0,
    dependency TEXT,
    array_job_id INTEGER,
    array_task_id INTEGER,
    array_task_count INTEGER,
    array_task_limit INTEGER,
    max_rss_kb INTEGER,
    submit_time INTEGER NOT NULL,
    start_time INTEGER,
    end_time INTEGER,
    pid INTEGER,
    pgid INTEGER,
    exit_code INTEGER,
    state_reason TEXT NOT NULL DEFAULT '',
    term_signal INTEGER,
    time_limit_secs INTEGER,
    assigned_gpus TEXT NOT NULL DEFAULT '',
    step_overlap INTEGER NOT NULL DEFAULT 0,
    allocated_cpus INTEGER,
    allocated_gpus INTEGER,
    script_path TEXT NOT NULL DEFAULT '',
    stdout_path TEXT NOT NULL DEFAULT '',
    stderr_path TEXT NOT NULL DEFAULT '',
    begin_time INTEGER,
    exclusive INTEGER NOT NULL DEFAULT 0,
    export_env TEXT NOT NULL DEFAULT '',
    open_mode TEXT NOT NULL DEFAULT 'truncate',
    [constraint] TEXT,
    requeue INTEGER NOT NULL DEFAULT 0,
    requeue_count INTEGER NOT NULL DEFAULT 0,
    process_context TEXT
);

CREATE TABLE IF NOT EXISTS attempts (job_id INTEGER PRIMARY KEY, body TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS attached_tickets (ticket TEXT PRIMARY KEY, job_id INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS task_steps (parent_job_id INTEGER PRIMARY KEY, step_job_id INTEGER NOT NULL UNIQUE);

CREATE INDEX IF NOT EXISTS pending_cpu ON jobs(requested_cpus * requested_tasks) WHERE state='PENDING' AND parent_job_id IS NULL;
CREATE INDEX IF NOT EXISTS pending_order ON jobs(priority DESC, submit_time, id) WHERE state='PENDING' AND parent_job_id IS NULL;
CREATE INDEX IF NOT EXISTS pending_begin ON jobs(begin_time, id) WHERE state='PENDING' AND parent_job_id IS NULL AND held=0;
CREATE INDEX IF NOT EXISTS active_jobs ON jobs(id) WHERE reserved=1 AND parent_job_id IS NULL;
CREATE INDEX IF NOT EXISTS job_state ON jobs(state);
CREATE INDEX IF NOT EXISTS job_end ON jobs(end_time);
CREATE INDEX IF NOT EXISTS array_members ON jobs(array_job_id, array_task_id) WHERE array_job_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS job_steps ON jobs(parent_job_id) WHERE parent_job_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS client_suspensions (job_id INTEGER PRIMARY KEY);
