use super::Store;
use crate::app::error::Result;
use rusqlite::params;

impl Store {
    pub(crate) fn record_peak_rss(&self, job: i64, rss: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE jobs SET max_rss_kb=MAX(COALESCE(max_rss_kb,0),?1) WHERE id=?2",
            params![rss, job],
        )?;
        Ok(())
    }
}
