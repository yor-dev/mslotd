use crate::app::error::Result;
use crate::model::cpu::Cpu;

use super::Store;

impl Store {
    pub(super) fn running_usage_totals(&self, partition: Option<&str>) -> Result<(Cpu, u64, u32)> {
        self.conn.query_row(
            "SELECT COALESCE(SUM(COALESCE(allocated_cpus, requested_cpus * requested_tasks)), 0), COALESCE(SUM(requested_memory_mb), 0),
                    COALESCE(SUM(COALESCE(allocated_gpus, requested_gpus)), 0)
             FROM jobs WHERE reserved=1 AND parent_job_id IS NULL AND (?1 IS NULL OR partition=?1)",
            rusqlite::params![partition],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(Into::into)
    }
}
