use serde::{Deserialize, Serialize};

use crate::app::error::Result;
use crate::submit::sbatch::parse_time_limit_secs;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Priority {
    pub kind: String,
    pub max_age: String,
    max_age_secs: u64,
    pub age: u32,
    pub fairshare: u32,
    pub job_size: u32,
    pub partition: u32,
    pub qos: u32,
}

impl Default for Priority {
    fn default() -> Self {
        Self {
            kind: "multifactor".into(),
            max_age: "14-0".into(),
            max_age_secs: 14 * 86400,
            age: 1000,
            fairshare: 0,
            job_size: 1000,
            partition: 1000,
            qos: 0,
        }
    }
}

impl Priority {
    pub fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let weight = || {
            value
                .parse::<u32>()
                .map_err(|_| format!("{key}: expected a nonnegative integer"))
        };
        match key {
            "MSLOTD_PRIORITY_TYPE" => match value {
                "basic" | "multifactor" => self.kind = value.into(),
                _ => return Err(format!("{key}: expected basic or multifactor").into()),
            },
            "MSLOTD_PRIORITY_MAX_AGE" => {
                let seconds = parse_time_limit_secs(value).map_err(|e| format!("{key}: {e}"))?;
                if seconds == 0 {
                    return Err(format!("{key} must be positive").into());
                }
                self.max_age_secs = seconds;
                self.max_age = value.into();
            }
            "MSLOTD_PRIORITY_WEIGHT_AGE" => self.age = weight()?,
            "MSLOTD_PRIORITY_WEIGHT_FAIRSHARE" => self.fairshare = weight()?,
            "MSLOTD_PRIORITY_WEIGHT_JOB_SIZE" => self.job_size = weight()?,
            "MSLOTD_PRIORITY_WEIGHT_PARTITION" => self.partition = weight()?,
            "MSLOTD_PRIORITY_WEIGHT_QOS" => self.qos = weight()?,
            _ => return Err(format!("unknown priority setting {key}").into()),
        }
        Ok(())
    }

    pub fn score(
        &self,
        held: bool,
        explicit: u32,
        nice: i32,
        seq: i64,
        waited: i64,
        cpu_share: f64,
    ) -> u32 {
        if held {
            return 0;
        }
        if explicit != 0 {
            return explicit;
        }
        if self.kind == "basic" {
            const TOP_PRIORITY: i64 = 0xffff_0000;
            let base = (TOP_PRIORITY - seq).max(1);
            return if base > i64::from(nice) + 1 {
                (base - i64::from(nice)) as u32
            } else {
                base as u32
            };
        }
        let age = (waited as f64 / self.max_age_secs as f64).clamp(0., 1.);
        // One owner, one service class and equally ranked partitions share the same factors.
        let common = f64::from(self.partition) + f64::from(self.fairshare) + f64::from(self.qos);
        (common + age * f64::from(self.age) + cpu_share.min(1.) * f64::from(self.job_size)
            - f64::from(nice))
        .max(1.) as u32
    }
}

#[cfg(test)]
mod tests {
    use super::Priority;

    #[test]
    fn age_is_linear_and_bounded() {
        let mut p = Priority::default();
        p.set("MSLOTD_PRIORITY_MAX_AGE", "1-0").unwrap();
        let score = |seconds| p.score(false, 0, 100, 1, seconds, 0.25);
        assert_eq!(score(-1), 1150);
        assert_eq!(score(43200), 1650);
        assert_eq!(score(86400), 2150);
        assert_eq!(score(172800), 2150);
    }

    #[test]
    fn only_a_hold_can_reduce_priority_to_zero() {
        let p = Priority::default();
        assert_eq!(p.score(false, 0, 2_147_483_645, 1, 0, 1.), 1);
        assert_eq!(p.score(false, 42, 0, 1, 0, 1.), 42);
        assert_eq!(p.score(true, 42, 0, 1, 0, 1.), 0);
    }
}
