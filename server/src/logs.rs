use std::{fmt::Display, net::IpAddr, time::Duration};

use colored::Colorize;
use itertools::Itertools;
use jiff::{ZonedDateTime, civil::DateTime};
use library::{LogLevel, threads::FFmpegProgress};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Remote,
    Local,
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub time: DateTime,
    pub level: LogLevel,
    pub address: Option<IpAddr>,
    pub message: LogMessage,
}

impl LogEntry {
    pub fn new(
        level: LogLevel,
        address: impl Into<Option<IpAddr>>,
        message: impl Into<LogMessage>,
    ) -> Self {
        Self {
            time: ZonedDateTime::now().into(),
            level,
            address: address.into(),
            message: message.into(),
        }
    }

    pub fn trace(address: impl Into<Option<IpAddr>>, message: impl Into<LogMessage>) -> Self {
        Self::new(LogLevel::Trace, address, message)
    }

    pub fn info(address: impl Into<Option<IpAddr>>, message: impl Into<LogMessage>) -> Self {
        Self::new(LogLevel::Info, address, message)
    }

    pub fn warning(address: impl Into<Option<IpAddr>>, message: impl Into<LogMessage>) -> Self {
        Self::new(LogLevel::Warning, address, message)
    }

    pub fn to_console_line(&self) -> String {
        format!(
            "{}{} {}",
            self.level.fixed_string().color(self.level.color()).bold(),
            self.address
                .as_ref()
                .map(|x| format!(" {x}"))
                .unwrap_or_default()
                .bright_blue()
                .bold(),
            self.message.to_console_line(),
        )
    }

    pub fn to_file_line(&self) -> String {
        format!(
            "({}) {}: {}",
            self.time.strftime("%Y-%m-%d %H:%M:%S"),
            self.level.fixed_string(),
            self.message,
        )
    }
}

/// Messages written to the log file and shown on the interface
#[derive(Debug, Clone)]
pub enum LogMessage {
    /// The server was stopped
    Stopped,
    Connected {
        name: String,
    },
    Disconnected,
    Accepted,
    Denied,
    SyncTimerStarted(Duration),
    SyncTimerExpired,
    Syncing(usize),
    FFmpeg {
        parts: Vec<(String, u64)>,
        message: String,
        origin: Origin,
    },
    Frame {
        width: u32,
        height: u32,
        data: Box<[u8]>,
    },
    Progress(FFmpegProgress),
    Other(String),
}

impl LogMessage {
    pub fn should_log(&self) -> bool {
        !matches!(self, Self::Frame { .. } | Self::Progress(_))
    }

    pub fn to_console_line(&self) -> String {
        match self {
            Self::Connected { name } => format!("Connected as {}", name.bold()),
            _ => self.to_string(),
        }
    }
}

impl Display for LogMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped => write!(f, "Stopped"),
            Self::Connected { name } => write!(f, "Connected as {name}"),
            Self::Disconnected => write!(f, "Disconnected"),
            Self::Accepted => write!(f, "Accepted"),
            Self::Denied => write!(f, "Denied"),
            Self::SyncTimerStarted(d) => {
                write!(f, "Sync timer started ({})", humantime::format_duration(*d))
            }
            Self::SyncTimerExpired => {
                write!(f, "Sync timer expired; new clients will not be synced")
            }
            Self::Syncing(n) => write!(f, "Syncing {n} video stream(s)..."),
            Self::FFmpeg {
                parts,
                message,
                origin,
            } => write!(
                f,
                "{{{}}} {}{message}",
                match origin {
                    Origin::Remote => "remote",
                    Origin::Local => "local",
                },
                parts
                    .iter()
                    .map(|x| format!("[{} @ 0x{:X}] ", x.0, x.1))
                    .join("")
            ),
            Self::Frame { .. } => write!(f, "Frame"),
            Self::Progress(_) => write!(f, "Progress"),
            Self::Other(message) => write!(f, "{message}"),
        }
    }
}

impl From<String> for LogMessage {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}
