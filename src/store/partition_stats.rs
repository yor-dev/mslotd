use crate::model::cpu::Cpu;

use super::Store;
use crate::app::error::Result;

pub(super) struct PartitionStats {
    pub(super) allocated_cpus: Cpu,
    pub(super) allocated_memory_mb: u64,
    pub(super) allocated_gpus: u32,
    pub(super) running_jobs: usize,
    pub(super) pending_jobs: usize,
    pub(super) used_gpu_ids: Vec<u32>,
}

impl Store {
    pub(super) fn load_partition_stats(&self, partition: &str) -> Result<PartitionStats> {
        let (allocated_cpus, allocated_memory_mb, allocated_gpus) =
            self.running_usage_totals(None)?;
        Ok(PartitionStats {
            allocated_cpus,
            allocated_memory_mb,
            allocated_gpus,
            running_jobs: self.count_top_level_jobs(partition, "reserved=1")?,
            pending_jobs: self.count_top_level_jobs(partition, "state='PENDING'")?,
            used_gpu_ids: {
                let mut ids = self.gpu_ids_in_use(None)?;
                ids.sort_unstable();
                ids
            },
        })
    }

    fn count_top_level_jobs(&self, partition: &str, condition: &str) -> Result<usize> {
        let count = self.conn.query_row(
            &format!("SELECT COUNT(*) FROM jobs WHERE {condition} AND parent_job_id IS NULL AND partition = ?1"),
            [partition],
            |row| row.get::<_, i64>(0),
        )?;
        Ok(count as usize)
    }
}
