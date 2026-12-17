use crate::app::error::{MslotdError, Result};

pub(crate) fn parse_signal_name(value: &str) -> Result<i32> {
    let normalized = value.trim().trim_start_matches("SIG").to_ascii_uppercase();
    let signal = match normalized.as_str() {
        "TERM" => nix::sys::signal::Signal::SIGTERM,
        "KILL" => nix::sys::signal::Signal::SIGKILL,
        "INT" => nix::sys::signal::Signal::SIGINT,
        "HUP" => nix::sys::signal::Signal::SIGHUP,
        "QUIT" => nix::sys::signal::Signal::SIGQUIT,
        "USR1" => nix::sys::signal::Signal::SIGUSR1,
        "USR2" => nix::sys::signal::Signal::SIGUSR2,
        "CONT" => nix::sys::signal::Signal::SIGCONT,
        "STOP" => nix::sys::signal::Signal::SIGSTOP,
        "TSTP" => nix::sys::signal::Signal::SIGTSTP,
        "ALRM" => nix::sys::signal::Signal::SIGALRM,
        other => {
            if let Ok(number) = other.parse::<i32>() {
                return Ok(number);
            }
            return Err(MslotdError::from(format!("unsupported signal: {value}")));
        }
    };
    Ok(signal as i32)
}
