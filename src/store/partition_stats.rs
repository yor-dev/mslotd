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
    pub(super) used_shards: Vec<u32>,
}

impl Store {
    pub(super) fn load_partition_stats(&self, partition: &str) -> Result<PartitionStats> {
        let (allocated_cpus, allocated_memory_mb, allocated_gpus) =
            self.running_usage_totals(None)?;
        let mut used_gpu_ids = Vec::new();
        let mut used_shards = vec![0; self.config().total_gpus as usize];
        for job in self.view().reserved_jobs()? {
            if job.shards == 0 {
                used_gpu_ids.extend(job.gpu_ids);
                continue;
            }
            for id in job.gpu_ids {
                if let Some(used) = used_shards.get_mut(id as usize) {
                    *used += job.shards;
                }
            }
        }
        used_gpu_ids.sort_unstable();
        Ok(PartitionStats {
            allocated_cpus,
            allocated_memory_mb,
            allocated_gpus,
            running_jobs: self.count_top_level_jobs(partition, "reserved=1")?,
            pending_jobs: self.count_top_level_jobs(partition, "state='PENDING'")?,
            used_gpu_ids,
            used_shards,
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
