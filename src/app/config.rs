use std::collections::HashMap;
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;

use crate::app::error::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimePaths {
    #[serde(default = "default_message_timeout")]
    pub message_timeout_secs: u32,
    pub run_dir: PathBuf,
    pub jobs_dir: PathBuf,
    pub socket_path: PathBuf,
    pub db_path: PathBuf,
}

fn default_message_timeout() -> u32 {
    10
}

impl RuntimePaths {
    pub fn message_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.message_timeout_secs.into())
    }

    pub fn load() -> Result<Self> {
        Self::from_settings(&Settings::read())
    }

    pub fn root(&self) -> &std::path::Path {
        self.run_dir.parent().expect("runtime root")
    }

    fn from_settings(settings: &Settings) -> Result<Self> {
        let root = match settings.value("MSLOTD_ROOT") {
            Some(root) if !root.is_empty() => PathBuf::from(root),
            Some(_) => return Err("MSLOTD_ROOT must not be empty".into()),
            None => {
                if let Some(error) = &settings.file_error {
                    return Err(format!("{error}; cannot determine the runtime directory; set MSLOTD_ROOT to the existing runtime path or fix MSLOTD_CONFIG").into());
                }
                home_dir()?.join(".local/share/mslotd")
            }
        };
        if !root.is_absolute() {
            return Err("MSLOTD_ROOT must be an absolute path".into());
        }
        let message_timeout_secs = match settings.value("MSLOTD_MESSAGE_TIMEOUT") {
            Some(value) => parse_message_timeout(&value)?,
            None => default_message_timeout(),
        };
        Ok(Self {
            message_timeout_secs,
            run_dir: root.join("run"),
            jobs_dir: root.join("lib/jobs"),
            socket_path: root.join("run/mslotd.sock"),
            db_path: root.join("lib/state.db"),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    #[serde(flatten)]
    pub paths: RuntimePaths,
    #[serde(default)]
    pub priority: super::priority::Priority,
    pub hostname: String,
    pub node_hostname: String,
    pub unavailable_reason: Option<String>,
    /// Why the GPU partitions accept no jobs; other partitions keep working.
    #[serde(default)]
    pub gpu_error: Option<String>,
    pub cancel_grace_secs: u64,
    pub total_cpus: u32,
    pub total_memory_mb: u64,
    pub total_gpus: u32,
    pub gpu_model: String,
    #[serde(default)]
    pub shards_per_gpu: u32,
    pub notify_command: Option<String>,
    features: Vec<String>,
    cpu_partitions: Vec<String>,
    gpu_partitions: Vec<String>,
    default_partition: String,
}

impl std::ops::Deref for AppConfig {
    type Target = RuntimePaths;
    fn deref(&self) -> &Self::Target {
        &self.paths
    }
}
impl std::ops::DerefMut for AppConfig {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.paths
    }
}

impl AppConfig {
    pub(crate) fn capacity(&self) -> [u64; 3] {
        [
            crate::model::cpu::Cpu::whole(self.total_cpus).0,
            self.total_memory_mb,
            self.total_gpus.into(),
        ]
    }

    pub fn load() -> Result<Self> {
        let mut settings = Settings::read();
        let paths = RuntimePaths::from_settings(&settings)?;
        let total_cpus = settings.number("MSLOTD_CPU_COUNT", false, available_parallelism);
        let total_memory_mb = settings.number("MSLOTD_MEMORY_MB", false, detect_total_memory_mb);
        if total_memory_mb > i64::MAX as u64 {
            settings
                .errors
                .push("MSLOTD_MEMORY_MB exceeds the supported integer range".into());
        }
        let mut gpu_error = None;
        let gpu = if settings.value("MSLOTD_GPU_COUNT").is_none() {
            match detect_gpu_info() {
                Ok(gpu) => gpu,
                Err(error) => {
                    gpu_error = Some(format!(
                        "{error}; fix the GPU or set MSLOTD_GPU_COUNT (0 without a GPU) and restart mslotd daemon"
                    ));
                    DetectedGpuInfo::default()
                }
            }
        } else {
            DetectedGpuInfo::default()
        };
        let total_gpus = settings.number("MSLOTD_GPU_COUNT", true, || Ok(gpu.count));
        let shards_per_gpu =
            settings.number("MSLOTD_SHARDS_PER_GPU", true, || Ok(gpu.shards_per_gpu));
        let gpu_model = settings.value("MSLOTD_GPU_MODEL").or(gpu.model);
        if gpu_model
            .as_ref()
            .is_some_and(|name| name.is_empty() || name.contains([':', ',', ' ']))
        {
            settings.errors.push(
                "MSLOTD_GPU_MODEL must be a nonempty GRES type without spaces, commas or colons"
                    .into(),
            );
        }
        let node_hostname = match hostname() {
            Ok(name) => name,
            Err(error) => {
                settings.errors.push(error.to_string());
                String::new()
            }
        };
        let hostname = match settings.value("MSLOTD_NODE_NAME") {
            Some(name) if !name.is_empty() && !name.contains([' ', ',', '\n']) => name,
            Some(_) => {
                settings.errors.push("invalid MSLOTD_NODE_NAME".into());
                String::new()
            }
            None => node_hostname.clone(),
        };
        let cpu_partitions = settings.partitions("MSLOTD_CPU_PARTITIONS", "cpu");
        let configured_gpu_partitions = settings.partitions("MSLOTD_GPU_PARTITIONS", "gpu");
        // Waiting GPU jobs would be ended if a detection failure removed their partition.
        let gpu_partitions = if total_gpus > 0
            || gpu_error.is_some()
            || settings.value("MSLOTD_GPU_PARTITIONS").is_some()
        {
            configured_gpu_partitions
        } else {
            Vec::new()
        };
        let mut features = settings
            .value("MSLOTD_FEATURES")
            .map(|value| parse_constraint_terms(&value))
            .unwrap_or_default();
        features.push("cpu".into());
        if total_gpus > 0 {
            features.push("gpu".into());
        }
        if let Some(model) = &gpu_model {
            features.push(model.to_ascii_lowercase().replace('-', "_"));
        }
        features.sort();
        features.dedup();
        if features.iter().any(|name| {
            !name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        }) {
            settings
                .errors
                .push("MSLOTD_FEATURES contains an invalid feature name".into());
        }
        let default_partition = cpu_partitions[0].clone();
        let mut priority = super::priority::Priority::default();
        for &key in CONFIG_KEYS {
            if key.starts_with("MSLOTD_PRIORITY_")
                && let Some(value) = settings.value(key)
                && let Err(error) = priority.set(key, &value)
            {
                settings.errors.push(error.to_string());
            }
        }
        let unavailable_reason = (!settings.errors.is_empty()).then(|| {
            format!(
                "{}; fix the configuration or detection failure and restart mslotd daemon",
                settings.errors.join("; ")
            )
        });
        Ok(Self {
            paths,
            priority,
            hostname,
            node_hostname,
            unavailable_reason,
            gpu_error,
            cancel_grace_secs: 2,
            total_cpus,
            total_memory_mb,
            total_gpus,
            gpu_model: gpu_model.unwrap_or_default(),
            shards_per_gpu,
            notify_command: settings
                .value("MSLOTD_NOTIFY_CMD")
                .filter(|value| !value.trim().is_empty()),
            features,
            cpu_partitions,
            gpu_partitions,
            default_partition,
        })
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        let root = self.root();
        fs::create_dir_all(root)?;
        fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(&self.run_dir)?;
        fs::create_dir_all(&self.jobs_dir)?;
        Ok(())
    }

    pub fn has_partition(&self, partition: &str) -> bool {
        self.active_partitions()
            .iter()
            .any(|name| name == partition)
    }

    pub fn default_partition(&self) -> &str {
        &self.default_partition
    }

    pub fn active_partitions(&self) -> Vec<String> {
        self.cpu_partitions
            .iter()
            .chain(self.gpu_partitions.iter())
            .cloned()
            .collect()
    }

    pub fn is_gpu_partition(&self, partition: &str) -> bool {
        self.gpu_partitions.iter().any(|name| name == partition)
    }

    pub(crate) fn partition_error(&self, partition: &str) -> Option<&str> {
        self.unavailable_reason.as_deref().or_else(|| {
            self.gpu_error
                .as_deref()
                .filter(|_| self.is_gpu_partition(partition))
        })
    }

    pub(crate) fn cpu_partitions(&self) -> &[String] {
        &self.cpu_partitions
    }

    pub(crate) fn gpu_partitions(&self) -> &[String] {
        &self.gpu_partitions
    }

    pub fn available_features_for_partition(&self, _partition: &str) -> Vec<&str> {
        self.features.iter().map(String::as_str).collect()
    }

    pub fn format_features(&self, partition: &str) -> String {
        self.available_features_for_partition(partition).join(",")
    }

    pub fn matches_constraint(&self, constraint: &str, partition: &str) -> bool {
        if constraint.trim().is_empty() {
            return true;
        }
        let features = self.available_features_for_partition(partition);
        // Every registered feature belongs to this node; unknown OR operands are invalid too.
        constraint
            .split(['&', '|'])
            .all(|term| features.contains(&term.trim()))
    }
}

fn available_parallelism() -> Result<u32> {
    #[cfg(target_os = "linux")]
    if let Some(cpus) = super::cgroup::cpus()? {
        return Ok(cpus);
    }
    Ok(std::thread::available_parallelism()?
        .get()
        .try_into()
        .map_err(|_| "CPU count exceeds u32")?)
}

fn detect_total_memory_mb() -> Result<u64> {
    #[cfg(target_os = "macos")]
    {
        let output = Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()?;
        if !output.status.success() {
            return Err("memory detection: sysctl failed".into());
        }
        let bytes: u64 = String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .map_err(|_| "memory detection: invalid hw.memsize")?;
        Ok(bytes / 1024 / 1024)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let total = parse_total_memory_mb(&fs::read_to_string("/proc/meminfo")?)
            .ok_or_else(|| "memory detection: MemTotal kB missing in /proc/meminfo")?;
        #[cfg(target_os = "linux")]
        let total = super::cgroup::memory_mb(total)?;
        Ok(total)
    }
}

#[cfg(any(test, not(target_os = "macos")))]
fn parse_total_memory_mb(contents: &str) -> Option<u64> {
    contents.lines().find_map(|line| {
        let mut parts = line.strip_prefix("MemTotal:")?.split_whitespace();
        let kb = parts.next()?.parse::<u64>().ok()?;
        (parts.next()? == "kB").then_some(kb / 1024)
    })
}

pub(crate) fn hostname() -> Result<String> {
    let mut bytes = vec![0u8; 256];
    if unsafe { nix::libc::gethostname(bytes.as_mut_ptr().cast(), bytes.len()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let length = bytes
        .iter()
        .position(|b| *b == 0)
        .ok_or("hostname is too long")?;
    let name = std::str::from_utf8(&bytes[..length]).map_err(|_| "hostname is not UTF-8")?;
    if name.is_empty() {
        return Err("hostname is empty".into());
    }
    Ok(name.into())
}

pub(crate) fn home_dir() -> Result<PathBuf> {
    if let Some(home) = env::var_os("HOME").filter(|home| !home.is_empty()) {
        return Ok(home.into());
    }
    unsafe {
        let entry = nix::libc::getpwuid(nix::libc::geteuid());
        if entry.is_null() || (*entry).pw_dir.is_null() {
            return Err(
                "cannot determine home directory; set MSLOTD_ROOT and MSLOTD_CONFIG".into(),
            );
        }
        use std::os::unix::ffi::OsStrExt;
        Ok(PathBuf::from(std::ffi::OsStr::from_bytes(
            std::ffi::CStr::from_ptr((*entry).pw_dir).to_bytes(),
        )))
    }
}

pub(crate) fn config_file_path() -> Result<PathBuf> {
    if let Some(path) = env::var_os("MSLOTD_CONFIG") {
        return Ok(path.into());
    }
    home_dir().map(|home| home.join(".config/mslotd/mslotd.env"))
}

pub(crate) fn validate_setting_name(name: &str) -> Result<()> {
    if name == "MSLOTD_ROOT" {
        return Err(
            "MSLOTD_ROOT cannot be changed with mslotd config; moving the runtime root would hide running jobs and history. Edit the configuration file manually and restart the daemon"
                .into(),
        );
    }
    if !CONFIG_KEYS.contains(&name) {
        return Err(format!("unknown MSLOTD setting {name}").into());
    }
    Ok(())
}

fn parse_message_timeout(value: &str) -> Result<u32> {
    value
        .parse::<u32>()
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| "MSLOTD_MESSAGE_TIMEOUT must be a positive integer in seconds".into())
}

pub(crate) fn validate_setting(name: &str, value: &str) -> Result<()> {
    validate_setting_name(name)?;
    let fail = |reason: &str| Err::<(), _>(format!("MSLOTD setting {name}: {reason}").into());
    match name {
        key if key.starts_with("MSLOTD_PRIORITY_") => {
            return super::priority::Priority::default().set(key, value);
        }
        "MSLOTD_MESSAGE_TIMEOUT" => {
            parse_message_timeout(value)?;
        }
        "MSLOTD_CPU_COUNT" => {
            let parsed: u32 = value
                .parse()
                .map_err(|_| format!("MSLOTD setting {name}: expected a positive integer"))?;
            if parsed == 0 {
                return fail("must be positive");
            }
        }
        "MSLOTD_MEMORY_MB" => {
            let parsed: u64 = value
                .parse()
                .map_err(|_| format!("MSLOTD setting {name}: expected a positive integer"))?;
            if parsed == 0 {
                return fail("must be positive");
            }
            if parsed > i64::MAX as u64 {
                return fail("exceeds the supported integer range");
            }
        }
        "MSLOTD_GPU_COUNT" | "MSLOTD_SHARDS_PER_GPU" => {
            value
                .parse::<u32>()
                .map_err(|_| format!("MSLOTD setting {name}: expected an integer"))?;
        }
        "MSLOTD_GPU_MODEL" => {
            if value.is_empty() || value.contains([':', ',', ' ']) {
                return fail("must be a nonempty GRES type without spaces, commas or colons");
            }
        }
        "MSLOTD_NODE_NAME" => {
            if value.is_empty() || value.contains([' ', ',', '\n']) {
                return fail("must be nonempty without spaces, commas or newlines");
            }
        }
        "MSLOTD_CPU_PARTITIONS" | "MSLOTD_GPU_PARTITIONS" => {
            let names = value.split(',').map(str::trim).collect::<Vec<_>>();
            if names
                .iter()
                .any(|name| name.is_empty() || name.chars().any(char::is_whitespace))
            {
                return fail("expected nonempty partition names without whitespace");
            }
        }
        "MSLOTD_FEATURES" => {
            let invalid = parse_constraint_terms(value).iter().any(|term| {
                !term
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
            });
            if invalid {
                return fail("feature names may use letters, digits, '_', '-' and '.'");
            }
        }
        "MSLOTD_NOTIFY_CMD" => {
            if value.contains('\n') || value.contains('\r') {
                return fail("cannot contain newlines");
            }
            if value.starts_with('"') {
                return fail("cannot start with a double quote");
            }
        }
        other => return Err(format!("unknown MSLOTD setting {other}").into()),
    }
    Ok(())
}

pub(crate) fn edited_setting(existing: &str, name: &str, value: Option<&str>) -> Option<String> {
    let mut lines = existing.lines().map(str::to_string).collect::<Vec<_>>();
    let matching = lines
        .iter()
        .enumerate()
        .filter_map(|(index, line)| {
            let (key, _) = line.trim().split_once('=')?;
            (key.trim() == name).then_some(index)
        })
        .collect::<Vec<_>>();
    match value {
        Some(value) => {
            if matching
                .last()
                .and_then(|&index| line_value(&lines[index]))
                .as_deref()
                == Some(value)
            {
                return None;
            }
            if let Some(&index) = matching.last() {
                lines[index] = format!("{name}={value}");
                for &duplicate in matching.iter().rev().skip(1) {
                    lines.remove(duplicate);
                }
            } else {
                lines.push(format!("{name}={value}"));
            }
        }
        None => {
            if matching.is_empty() {
                return None;
            }
            for &index in matching.iter().rev() {
                lines.remove(index);
            }
        }
    }
    let mut content = lines.join("\n");
    if !content.is_empty() {
        content.push('\n');
    }
    Some(content)
}

fn line_value(line: &str) -> Option<String> {
    let value = line.trim().split_once('=')?.1.trim();
    Some(decode_file_value(value))
}

fn decode_file_value(value: &str) -> String {
    if value.starts_with('"') && value.ends_with('"') && value.len() >= 2 {
        value[1..value.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\\\", "\\")
    } else {
        value.to_string()
    }
}

fn parse_constraint_terms(value: &str) -> Vec<String> {
    let mut features = value
        .split([',', '&'])
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    features.sort();
    features.dedup();
    features
}

#[derive(Default)]
struct DetectedGpuInfo {
    count: u32,
    model: Option<String>,
    shards_per_gpu: u32,
}

fn detect_gpu_info() -> Result<DetectedGpuInfo> {
    let candidates = env::var_os("PATH")
        .into_iter()
        .flat_map(|path| {
            env::split_paths(&path)
                .map(|directory| directory.join("nvidia-smi"))
                .collect::<Vec<_>>()
        })
        .chain(nvidia_smi_candidates().iter().skip(1).map(PathBuf::from));
    let mut found = None;
    for path in candidates {
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                found = Some(path);
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("GPU detection: {}: {error}", path.display()).into()),
        }
    }
    let Some(path) = found else {
        return Ok(DetectedGpuInfo::default());
    };
    let output = Command::new(&path)
        .args([
            "--query-gpu=name,memory.total",
            "--format=csv,noheader,nounits",
        ])
        .output()
        .map_err(|error| format!("GPU detection: {}: {error}", path.display()))?;
    if !output.status.success() {
        return Err(format!(
            "GPU detection: nvidia-smi failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    let stdout = String::from_utf8(output.stdout)
        .map_err(|_| "GPU detection: invalid UTF-8 from nvidia-smi")?;
    if stdout.starts_with("No devices were found") {
        return Err("GPU detection: nvidia-smi found no devices".into());
    }
    let (names, memory): (Vec<_>, Vec<_>) = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| line.rsplit_once(',').unwrap_or((line, "")))
        .unzip();
    let model = names
        .first()
        .map(|name| normalize_gpu_name(name))
        .filter(|first| names.iter().all(|name| normalize_gpu_name(name) == *first));
    Ok(DetectedGpuInfo {
        count: names
            .len()
            .try_into()
            .map_err(|_| "GPU count exceeds u32")?,
        model,
        shards_per_gpu: shards_for_memory(&memory),
    })
}

/// One shard per GB of the smallest GPU, or none if a GPU does not report its memory.
fn shards_for_memory(memory_mib: &[&str]) -> u32 {
    memory_mib
        .iter()
        .map(|value| value.trim().parse::<u32>().unwrap_or(0))
        .min()
        .map_or(0, |mib| mib.saturating_add(512) / 1024)
}

fn nvidia_smi_candidates() -> &'static [&'static str] {
    &["nvidia-smi", "/usr/bin/nvidia-smi", "/bin/nvidia-smi"]
}

fn normalize_gpu_name(value: &str) -> String {
    let trimmed = value.trim().trim_start_matches("NVIDIA ").trim();
    if trimmed.eq_ignore_ascii_case("H200") {
        return "H200".to_string();
    }

    let compact = trimmed
        .replace("GeForce", "")
        .replace("Tesla", "")
        .replace("RTX ", "RTX")
        .replace("GTX ", "GTX")
        .replace("  ", " ");
    compact.split_whitespace().collect::<String>()
}

const CONFIG_KEYS: &[&str] = &[
    "MSLOTD_MESSAGE_TIMEOUT",
    "MSLOTD_ROOT",
    "MSLOTD_PRIORITY_TYPE",
    "MSLOTD_PRIORITY_MAX_AGE",
    "MSLOTD_PRIORITY_WEIGHT_AGE",
    "MSLOTD_PRIORITY_WEIGHT_FAIRSHARE",
    "MSLOTD_PRIORITY_WEIGHT_JOB_SIZE",
    "MSLOTD_PRIORITY_WEIGHT_PARTITION",
    "MSLOTD_PRIORITY_WEIGHT_QOS",
    "MSLOTD_CPU_COUNT",
    "MSLOTD_MEMORY_MB",
    "MSLOTD_GPU_COUNT",
    "MSLOTD_GPU_MODEL",
    "MSLOTD_SHARDS_PER_GPU",
    "MSLOTD_NODE_NAME",
    "MSLOTD_CPU_PARTITIONS",
    "MSLOTD_GPU_PARTITIONS",
    "MSLOTD_FEATURES",
    "MSLOTD_NOTIFY_CMD",
];

struct Settings {
    file_error: Option<String>,
    values: HashMap<String, String>,
    errors: Vec<String>,
}

impl Settings {
    fn read() -> Self {
        let mut settings = Self {
            file_error: None,
            values: HashMap::new(),
            errors: Vec::new(),
        };
        let explicit = env::var_os("MSLOTD_CONFIG");
        let path = match explicit
            .as_ref()
            .map(PathBuf::from)
            .map(Ok)
            .unwrap_or_else(|| home_dir().map(|home| home.join(".config/mslotd/mslotd.env")))
        {
            Ok(path) => path,
            Err(error) => {
                settings.errors.push(error.to_string());
                return settings;
            }
        };
        let contents = match fs::read_to_string(&path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && explicit.is_none() => {
                String::new()
            }
            Err(error) => {
                let error = format!("{}: {error}", path.display());
                settings.file_error = Some(error.clone());
                settings.errors.push(error);
                String::new()
            }
        };
        for (index, line) in contents.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fail = |message: String| format!("{}:{}: {message}", path.display(), index + 1);
            let Some((key, value)) = line.split_once('=') else {
                settings.errors.push(fail("expected NAME=value".into()));
                continue;
            };
            let (key, value) = (key.trim(), value.trim());
            if !CONFIG_KEYS.contains(&key) {
                settings.errors.push(fail(format!("unknown setting {key}")));
                continue;
            }
            let value = if value.starts_with('"') {
                if !value.ends_with('"') || value.len() < 2 {
                    settings
                        .errors
                        .push(fail(format!("unterminated quoted value for {key}")));
                    continue;
                }
                value[1..value.len() - 1]
                    .replace("\\\"", "\"")
                    .replace("\\\\", "\\")
            } else {
                value.into()
            };
            settings.values.insert(key.into(), value);
        }
        for (name, value) in env::vars_os() {
            let name = name.to_string_lossy();
            if CONFIG_KEYS.contains(&name.as_ref()) && value.to_str().is_none() {
                settings.errors.push(format!("{name}: value is not UTF-8"));
            }
            if name.starts_with("MSLOTD_")
                && !CONFIG_KEYS.contains(&name.as_ref())
                && !matches!(name.as_ref(), "MSLOTD_CONFIG" | "MSLOTD_KEEPER_TEST_FD")
            {
                settings.errors.push(format!("unknown setting {name}"));
            }
        }
        settings
    }

    fn value(&self, key: &str) -> Option<String> {
        env::var(key).ok().or_else(|| self.values.get(key).cloned())
    }

    fn number<T>(&mut self, key: &str, zero_allowed: bool, detect: impl FnOnce() -> Result<T>) -> T
    where
        T: std::str::FromStr + Default + PartialEq,
    {
        let result = match self.value(key) {
            Some(value) => value
                .parse::<T>()
                .map_err(|_| format!("{key}={value}: expected an integer")),
            None => detect().map_err(|error| format!("{key}: {error}")),
        };
        match result {
            Ok(value) if zero_allowed || value != T::default() => value,
            Ok(_) => {
                self.errors.push(format!("{key} must be positive"));
                T::default()
            }
            Err(error) => {
                self.errors.push(error);
                T::default()
            }
        }
    }

    fn partitions(&mut self, key: &str, default: &str) -> Vec<String> {
        let values = self
            .value(key)
            .unwrap_or_else(|| default.into())
            .split(',')
            .map(str::trim)
            .map(str::to_string)
            .collect::<Vec<_>>();
        if values
            .iter()
            .any(|name| name.is_empty() || name.chars().any(char::is_whitespace))
        {
            self.errors
                .push(format!("{key}: expected nonempty partition names"));
        }
        values
    }
}

#[cfg(test)]
mod tests {
    use super::{nvidia_smi_candidates, parse_total_memory_mb, shards_for_memory};

    #[test]
    fn default_shards_match_gpu_memory_in_gb() {
        assert_eq!(shards_for_memory(&[" 12282"]), 12);
        assert_eq!(shards_for_memory(&["81920", "81920"]), 80);
        assert_eq!(shards_for_memory(&["81920", "24564"]), 24);
        assert_eq!(shards_for_memory(&[" [N/A]"]), 0);
        assert_eq!(shards_for_memory(&[]), 0);
    }

    #[test]
    fn failed_cpu_and_memory_detection_is_recorded_without_a_usable_capacity() {
        for name in ["MSLOTD_CPU_COUNT", "MSLOTD_MEMORY_MB"] {
            let mut settings = super::Settings {
                file_error: None,
                values: Default::default(),
                errors: vec![],
            };
            let count: u64 = settings.number(name, false, || Err("detection failed".into()));
            assert_eq!(count, 0);
            assert_eq!(settings.errors, vec![format!("{name}: detection failed")]);
        }
    }

    #[test]
    fn includes_common_nvidia_smi_locations() {
        let candidates = nvidia_smi_candidates();
        assert!(candidates.contains(&"nvidia-smi"));
    }

    #[test]
    fn parses_total_memory_from_proc_meminfo() {
        let meminfo = "MemTotal:       65843092 kB\nMemFree:         1024000 kB\n";
        assert_eq!(parse_total_memory_mb(meminfo), Some(64_299));
    }

    #[test]
    fn ignores_meminfo_without_memtotal_kb() {
        let meminfo = "MemFree:         1024000 kB\n";
        assert_eq!(parse_total_memory_mb(meminfo), None);
    }

    #[test]
    fn ignores_meminfo_with_unexpected_unit() {
        let meminfo = "MemTotal:       65843092 MB\n";
        assert_eq!(parse_total_memory_mb(meminfo), None);
    }
}
