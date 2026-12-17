use crate::app::error::Result;
use nix::libc;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
enum Resource {
    As,
    Core,
    Cpu,
    Data,
    Fsize,
    Memlock,
    Nofile,
    Nproc,
    Rss,
    Stack,
}

impl Resource {
    fn raw(self) -> u64 {
        match self {
            Self::As => libc::RLIMIT_AS as u64,
            Self::Core => libc::RLIMIT_CORE as u64,
            Self::Cpu => libc::RLIMIT_CPU as u64,
            Self::Data => libc::RLIMIT_DATA as u64,
            Self::Fsize => libc::RLIMIT_FSIZE as u64,
            Self::Memlock => libc::RLIMIT_MEMLOCK as u64,
            Self::Nofile => libc::RLIMIT_NOFILE as u64,
            Self::Nproc => libc::RLIMIT_NPROC as u64,
            Self::Rss => libc::RLIMIT_RSS as u64,
            Self::Stack => libc::RLIMIT_STACK as u64,
        }
    }
    fn get(self) -> std::io::Result<libc::rlimit> {
        let mut limit = std::mem::MaybeUninit::uninit();
        if unsafe { libc::getrlimit(self.raw() as _, limit.as_mut_ptr()) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { limit.assume_init() })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SoftLimit {
    resource: Resource,
    value: u64,
}

fn limits() -> Result<Vec<SoftLimit>> {
    use Resource::*;
    [
        As, Core, Cpu, Data, Fsize, Memlock, Nofile, Nproc, Rss, Stack,
    ]
    .into_iter()
    .map(|resource| {
        Ok(SoftLimit {
            resource,
            value: resource.get()?.rlim_cur,
        })
    })
    .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ProcessContext {
    pub umask: libc::mode_t,
    limits: Vec<SoftLimit>,
}

impl ProcessContext {
    pub fn capture() -> Result<Self> {
        let limits = limits()?;
        let umask = if let Ok(value) = std::env::var("SLURM_UMASK") {
            libc::mode_t::from_str_radix(&value, 8)
                .ok()
                .filter(|mask| *mask <= 0o777)
                .ok_or("SLURM_UMASK must be an octal file mask between 0000 and 0777")?
        } else {
            let mask = unsafe { libc::umask(0) };
            unsafe { libc::umask(mask) };
            mask
        };
        Ok(Self { umask, limits })
    }

    pub fn validate(&self) -> Result<()> {
        for limit in &self.limits {
            let hard = limit.resource.get()?.rlim_max;
            if limit.value > hard {
                return Err(format!(
                    "cannot propagate {:?} soft limit {} above this supervisor's hard limit {hard}",
                    limit.resource, limit.value
                )
                .into());
            }
        }
        Ok(())
    }

    pub fn apply(&self) -> std::io::Result<()> {
        unsafe { libc::umask(self.umask) };
        for limit in &self.limits {
            let mut value = limit.resource.get()?;
            value.rlim_cur = limit.value;
            if unsafe { libc::setrlimit(limit.resource.raw() as _, &value) } < 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }

    pub fn files<T>(&self, create: impl FnOnce() -> T) -> T {
        let _mask = FileMask(unsafe { libc::umask(self.umask) });
        create()
    }
}

struct FileMask(libc::mode_t);
impl Drop for FileMask {
    fn drop(&mut self) {
        unsafe { libc::umask(self.0) };
    }
}
