use rusqlite::types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cpu(pub u64);

impl Cpu {
    pub fn whole(n: u32) -> Self {
        Self(u64::from(n) * 1000)
    }

    pub fn for_tasks(self, tasks: u32) -> Self {
        Self(self.0.saturating_mul(u64::from(tasks)))
    }
}

impl FromStr for Cpu {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = "expected a CPU count with at most three decimal places";
        let (whole, fraction) = s.split_once('.').unwrap_or((s, "0"));
        let whole = whole.parse::<u32>().map_err(|_| invalid)?;
        if fraction.len() > 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid);
        }
        let part = fraction.parse::<u64>().map_err(|_| invalid)?;
        Ok(Self(
            Self::whole(whole).0 + part * 10u64.pow(3 - fraction.len() as u32),
        ))
    }
}

impl fmt::Display for Cpu {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0 / 1000)?;
        if !self.0.is_multiple_of(1000) {
            write!(
                f,
                ".{}",
                format!("{:03}", self.0 % 1000).trim_end_matches('0')
            )?;
        }
        Ok(())
    }
}

// Persist CPU counts in cores. Only scheduling arithmetic uses millicpus.
impl Serialize for Cpu {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_multiple_of(1000) {
            s.serialize_u64(self.0 / 1000)
        } else {
            s.serialize_f64(self.0 as f64 / 1000.0)
        }
    }
}

impl<'de> Deserialize<'de> for Cpu {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        serde_json::Number::deserialize(d)?
            .to_string()
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl ToSql for Cpu {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok((self.0 as f64 / 1000.0).into())
    }
}

impl FromSql for Cpu {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let cores = f64::column_result(value)?;
        Ok(Self((cores * 1000.0).round() as u64))
    }
}

pub(crate) mod resources {
    use super::*;

    pub fn serialize<S: Serializer>(v: &[u64; 3], s: S) -> Result<S::Ok, S::Error> {
        (Cpu(v[0]), v[1], v[2]).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u64; 3], D::Error> {
        let (cpu, mem, gpu) = <(Cpu, u64, u64)>::deserialize(d)?;
        Ok([cpu.0, mem, gpu])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_counts_round_trip_in_core_units() {
        for milli in 1..=2000 {
            let cpu = Cpu(milli);
            let text = cpu.to_string();
            assert_eq!(text.parse::<Cpu>().unwrap(), cpu);
            let json = serde_json::to_string(&cpu).unwrap();
            assert_eq!(json, text);
            assert_eq!(serde_json::from_str::<Cpu>(&json).unwrap(), cpu);
        }
    }
}
