use super::Store;
use crate::app::error::Result;
use crate::model::job::{JobRecord, NodeInfo};

pub(crate) struct ReadView<'a> {
    pub(super) conn: &'a rusqlite::Connection,
    pub(super) config: &'a crate::app::config::AppConfig,
    store: &'a Store,
}

impl Store {
    pub(crate) fn view(&self) -> ReadView<'_> {
        ReadView {
            conn: &self.conn,
            config: &self.config,
            store: self,
        }
    }
}

impl ReadView<'_> {
    pub(crate) fn config(&self) -> &crate::app::config::AppConfig {
        self.config
    }
    pub(crate) fn node_info(&self) -> Result<NodeInfo> {
        self.store.node_info()
    }
    /// Returns the matching job IDs and whether they are the elements of a whole array.
    pub(crate) fn resolve_job(&self, id: i64, task: Option<i32>) -> Result<(Vec<i64>, bool)> {
        let mut statement = self.conn.prepare(
            "SELECT id, array_job_id IS ?1 FROM jobs
             WHERE (id=?1 OR array_job_id=?1) AND (?2 IS NULL OR array_task_id=?2) ORDER BY id",
        )?;
        let rows = statement
            .query_map((id, task), |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(i64, bool)>>>()?;
        let all_elements = task.is_none() && rows.iter().any(|(_, element)| *element);
        Ok((rows.into_iter().map(|(id, _)| id).collect(), all_elements))
    }
    pub(crate) fn list_steps(&self, parent: i64) -> Result<Vec<JobRecord>> {
        self.store.list_steps(parent)
    }
    pub(crate) fn get_job(&self, id: i64) -> Result<Option<JobRecord>> {
        use rusqlite::OptionalExtension;
        let columns = super::JOB_SELECT_COLUMNS.replace("export_env", "'[]' AS export_env");
        Ok(self
            .conn
            .query_row(
                &format!("SELECT {columns} FROM jobs WHERE id=?1"),
                [id],
                super::map_job(self.config()),
            )
            .optional()?)
    }
}
