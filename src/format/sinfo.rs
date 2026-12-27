use crate::app::config::AppConfig;
use crate::model::job::PartitionInfo;

use super::table::{TableColumn, print_table};

#[derive(Debug, Clone, Copy)]
pub enum SinfoField {
    Partition,
    Hostnames,
    State,
    StateLong,
    Available,
    Size,
    Root,
    OverSubscribe,
    Groups,
    Reservation,
    TimeLimit,
    Nodes,
    GresUsed,
    Gres,
    Features,
    Cpus,
    Memory,
    MemoryAllocated,
}

impl SinfoField {
    pub fn header(self) -> &'static str {
        match self {
            Self::Partition => "PARTITION",
            Self::Hostnames => "HOSTNAMES",
            Self::State | Self::StateLong => "STATE",
            Self::Available => "AVAIL",
            Self::Size => "JOB_SIZE",
            Self::Root => "ROOT",
            Self::OverSubscribe => "OVERSUBS",
            Self::Groups => "GROUPS",
            Self::Reservation => "RESERVATION",
            Self::TimeLimit => "TIMELIMIT",
            Self::Nodes => "NODES",
            Self::GresUsed => "GRES_USED",
            Self::Gres => "GRES",
            Self::Features => "FEATURES",
            Self::Cpus => "CPUS",
            Self::Memory => "MEMORY",
            Self::MemoryAllocated => "MEM_ALLOC",
        }
    }
    pub fn width(self) -> usize {
        match self {
            Self::Partition => 10,
            Self::Hostnames => 15,
            Self::State => 5,
            Self::StateLong => 10,
            Self::Available => 5,
            Self::Size => 10,
            Self::Root => 4,
            Self::OverSubscribe => 8,
            Self::Groups => 10,
            Self::Reservation => 11,
            Self::TimeLimit => 10,
            Self::Nodes => 6,
            Self::GresUsed | Self::Gres => 25,
            Self::Features => 24,
            Self::Cpus => 6,
            Self::Memory => 10,
            Self::MemoryAllocated => 10,
        }
    }
    pub fn right_align(self) -> bool {
        matches!(self, Self::Cpus | Self::Memory | Self::MemoryAllocated)
    }
    pub fn render(self, config: &AppConfig, partition: &PartitionInfo) -> String {
        if config.unavailable_reason.is_some()
            && matches!(self, Self::Cpus | Self::Memory | Self::Gres)
        {
            return "UNKNOWN".into();
        }
        if matches!(self, Self::Gres) && config.partition_error(&partition.name).is_some() {
            return "UNKNOWN".into();
        }

        match self {
            Self::Partition => {
                if partition.name == config.default_partition() {
                    format!("{}*", partition.name)
                } else {
                    partition.name.clone()
                }
            }
            Self::Hostnames => partition.hostname.clone(),
            Self::State => partition.state.clone(),
            Self::StateLong => long_state(&partition.state).into(),
            Self::Available => "up".into(),
            Self::Size => "1".into(),
            Self::Root => "no".into(),
            Self::OverSubscribe => "NO".into(),
            Self::Groups => "all".into(),
            Self::Reservation => String::new(),
            Self::TimeLimit => "infinite".into(),
            Self::Nodes => "1".into(),
            Self::GresUsed => partition.gres_used.clone(),
            Self::Gres => {
                if partition.total_gpus == 0 {
                    return "(null)".into();
                }
                let mut gres = if config.gpu_model.is_empty() {
                    format!("gpu:{}", partition.total_gpus)
                } else {
                    format!("gpu:{}:{}", config.gpu_model, partition.total_gpus)
                };
                if config.shards_per_gpu > 0 {
                    let shards = u64::from(config.shards_per_gpu) * u64::from(partition.total_gpus);
                    gres += &format!(",shard:{shards}");
                }
                gres
            }
            Self::Features => partition.features.clone(),
            Self::Cpus => partition.total_cpus.to_string(),
            Self::Memory => partition.total_memory_mb.to_string(),
            Self::MemoryAllocated => partition.allocated_memory_mb.to_string(),
        }
    }
}

pub fn print_sinfo(
    config: &AppConfig,
    partitions: &[PartitionInfo],
    fields: &[SinfoField],
    noheader: bool,
) {
    print_table(
        fields.iter().map(|field| TableColumn {
            header: field.header().to_string(),
            width: if matches!(field, SinfoField::Hostnames) {
                partitions
                    .iter()
                    .map(|row| row.hostname.chars().count())
                    .max()
                    .unwrap_or(0)
                    .max(field.width())
            } else {
                field.width()
            },
            right_align: field.right_align(),
        }),
        partitions.iter().map(|partition| {
            fields
                .iter()
                .map(|field| field.render(config, partition))
                .collect::<Vec<_>>()
        }),
        noheader,
    );
}

pub fn parse_sinfo_fields(
    value: Option<&str>,
    long: bool,
) -> std::result::Result<Vec<SinfoField>, String> {
    match value {
        None if long => Ok(vec![
            SinfoField::Partition,
            SinfoField::Available,
            SinfoField::TimeLimit,
            SinfoField::Size,
            SinfoField::Root,
            SinfoField::OverSubscribe,
            SinfoField::Groups,
            SinfoField::Nodes,
            SinfoField::StateLong,
            SinfoField::Reservation,
            SinfoField::Hostnames,
        ]),
        None => Ok(vec![
            SinfoField::Partition,
            SinfoField::Available,
            SinfoField::TimeLimit,
            SinfoField::Nodes,
            SinfoField::State,
            SinfoField::Hostnames,
        ]),
        Some(spec) if spec.contains('%') => parse_percent_sinfo_fields(spec),
        Some(spec) => spec
            .split(',')
            .map(|field| match field.trim().to_ascii_lowercase().as_str() {
                "partition" => Ok(SinfoField::Partition),
                "nodehost" | "nodelist" => Ok(SinfoField::Hostnames),
                "statecompact" => Ok(SinfoField::State),
                "features" => Ok(SinfoField::Features),
                "statelong" => Ok(SinfoField::StateLong),
                "available" => Ok(SinfoField::Available),
                "size" => Ok(SinfoField::Size),
                "root" => Ok(SinfoField::Root),
                "oversubscribe" => Ok(SinfoField::OverSubscribe),
                "groups" => Ok(SinfoField::Groups),
                "reservation" => Ok(SinfoField::Reservation),
                "time" => Ok(SinfoField::TimeLimit),
                "nodes" => Ok(SinfoField::Nodes),
                "cpus" => Ok(SinfoField::Cpus),
                "memory" => Ok(SinfoField::Memory),
                "allocmem" => Ok(SinfoField::MemoryAllocated),
                "gresused" => Ok(SinfoField::GresUsed),
                "gres" => Ok(SinfoField::Gres),
                other => Err(format!("unsupported sinfo field: {other}")),
            })
            .collect(),
    }
}

fn parse_percent_sinfo_fields(spec: &str) -> std::result::Result<Vec<SinfoField>, String> {
    super::parse_percent_tokens(spec)?
        .into_iter()
        .map(|code| match code {
            'P' => Ok(SinfoField::Partition),
            'N' => Ok(SinfoField::Hostnames),
            't' => Ok(SinfoField::State),
            'T' => Ok(SinfoField::StateLong),
            'a' => Ok(SinfoField::Available),
            's' => Ok(SinfoField::Size),
            'r' => Ok(SinfoField::Root),
            'h' => Ok(SinfoField::OverSubscribe),
            'g' => Ok(SinfoField::Groups),
            'i' => Ok(SinfoField::Reservation),
            'l' => Ok(SinfoField::TimeLimit),
            'D' => Ok(SinfoField::Nodes),
            'f' => Ok(SinfoField::Features),
            'G' => Ok(SinfoField::Gres),
            'c' => Ok(SinfoField::Cpus),
            'm' => Ok(SinfoField::Memory),
            other => Err(format!("unsupported sinfo format code: %{other}")),
        })
        .collect()
}

fn long_state(state: &str) -> &str {
    match state {
        "alloc" => "allocated",
        "mix" => "mixed",
        _ => state,
    }
}
