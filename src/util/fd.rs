use crate::app::error::Result;

pub(crate) fn open_descriptors() -> Result<Vec<i32>> {
    std::fs::read_dir("/dev/fd")?
        .map(|entry| {
            entry?
                .file_name()
                .to_str()
                .ok_or_else(|| crate::app::error::MslotdError::from("invalid descriptor name"))?
                .parse::<i32>()
                .map_err(|_| "invalid descriptor number".into())
        })
        .collect()
}
