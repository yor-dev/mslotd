use crate::app::error::Result;
use nix::libc;

pub(crate) fn stopped(pid: i32) -> Result<Option<bool>> {
    #[cfg(target_os = "linux")]
    {
        let stat = match std::fs::read(format!("/proc/{pid}/stat")) {
            Ok(stat) => stat,
            Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH)) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let end = stat
            .iter()
            .rposition(|&byte| byte == b')')
            .ok_or("invalid process stat")?;
        let state = *stat.get(end + 2).ok_or("incomplete process stat")?;
        Ok(Some(matches!(state, b'T' | b't')))
    }
    #[cfg(target_os = "macos")]
    {
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let size = std::mem::size_of_val(&info) as i32;
        let read = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdinfo).cast(),
                size,
            )
        };
        if read <= 0 {
            let error = std::io::Error::last_os_error();
            return if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(None)
            } else {
                Err(error.into())
            };
        }
        if read != size {
            return Err("incomplete process info".into());
        }
        Ok(Some(info.pbi_status == libc::SSTOP))
    }
}
