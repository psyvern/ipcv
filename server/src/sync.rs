use indexmap::IndexMap;
use library::LogLevel;
use std::{
    fs::File,
    io::Write,
    net::IpAddr,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{process::Command, sync::broadcast, task::JoinSet};

use crate::{LogEntry, LogMessage};

pub fn parse_timeout_input(input: &str) -> Result<Duration, String> {
    let s = input.trim();
    s.parse::<u64>()
        .map(Duration::from_secs)
        .or_else(|_| humantime::parse_duration(s).map_err(|e| format!("Invalid duration: {e}")))
}

#[derive(Debug)]
enum Timer {
    Idle,
    Running(Instant),
    Expired,
}

#[derive(Debug)]
struct SyncedStream {
    directory: PathBuf,
    first_frame_at: Option<Instant>,
    ended_at: Option<Instant>,
}

#[derive(Debug)]
pub struct SyncState {
    timeout: Duration,
    timer: Timer,
    streams: IndexMap<IpAddr, SyncedStream>,
}

impl SyncState {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            timer: Timer::Idle,
            streams: IndexMap::new(),
        }
    }

    pub fn pending_deadline(&self) -> Option<Instant> {
        match self.timer {
            Timer::Running(d) => Some(d),
            _ => None,
        }
    }

    pub fn on_timer_expired(&mut self) -> LogEntry {
        self.timer = Timer::Expired;
        LogEntry::info(None, LogMessage::SyncTimerExpired)
    }

    pub fn synced_count(&self) -> usize {
        self.streams.values().filter(|s| s.first_frame_at.is_some()).count()
    }

    pub fn on_accepted(&mut self, addr: IpAddr, directory: PathBuf) -> Option<LogEntry> {
        let expired = match self.timer {
            Timer::Expired => true,
            Timer::Running(d) => Instant::now() >= d,
            Timer::Idle => false,
        };
        if expired {
            let msg = if self.streams.contains_key(&addr) {
                "Late reconnection: original stream will still be synced, new stream will not be synced"
            } else {
                "Late stream: accepted after sync timeout expired, will not be synced"
            };
            return Some(LogEntry::warning(addr, msg.to_owned()));
        }

        self.streams.insert(
            addr,
            SyncedStream { directory, first_frame_at: None, ended_at: None },
        );
        None
    }

    pub fn on_frame(&mut self, addr: IpAddr, active_dir: &Path) -> Option<LogEntry> {
        let stream = self.streams.get_mut(&addr)?;
        if stream.directory != active_dir || stream.first_frame_at.is_some() {
            return None;
        }
        let now = Instant::now();
        stream.first_frame_at = Some(now);

        if matches!(self.timer, Timer::Idle) {
            self.timer = Timer::Running(now + self.timeout);
            Some(LogEntry::info(addr, LogMessage::SyncTimerStarted(self.timeout)))
        } else {
            Some(LogEntry::info(addr, "Updated sync timestamp".to_owned()))
        }
    }

    pub fn on_disconnected(&mut self, addr: IpAddr, active_dir: &Path) {
        if let Some(s) = self.streams.get_mut(&addr)
            && s.directory == active_dir
            && s.ended_at.is_none()
        {
            s.ended_at = Some(Instant::now());
        }
    }

    pub async fn sync_on_shutdown(
        &self,
        output: &broadcast::Sender<LogEntry>,
        log_file: &mut File,
        level: LogLevel,
    ) {
        let Some(sync_ts) = self.streams.values().filter_map(|s| s.first_frame_at).max() else {
            return;
        };

        let mut tasks = JoinSet::new();
        for (&addr, s) in &self.streams {
            let Some(start) = s.first_frame_at else { continue };
            let offset = sync_ts.saturating_duration_since(start);
            if offset < Duration::from_millis(1) {
                continue;
            }
            if s.ended_at.is_some_and(|end| end <= sync_ts) {
                log_shutdown(
                    LogEntry::warning(
                        addr,
                        format!("Ended before sync timestamp (offset {:.2}s); keeping original output.ts", offset.as_secs_f64()),
                    ),
                    output,
                    log_file,
                    level,
                );
                continue;
            }
            log_shutdown(
                LogEntry::info(addr, format!("Trimming {:.3}s from output.ts...", offset.as_secs_f64())),
                output,
                log_file,
                level,
            );
            let dir = s.directory.clone();
            tasks.spawn(async move { (addr, offset, trim(&dir, offset).await) });
        }

        while let Some(Ok((addr, offset, res))) = tasks.join_next().await {
            let entry = match res {
                Ok(()) => LogEntry::info(addr, format!("Synced output.ts (trimmed {:.3}s)", offset.as_secs_f64())),
                Err(e) => LogEntry::new(LogLevel::Error, addr, format!("Failed to sync output.ts: {e}")),
            };
            log_shutdown(entry, output, log_file, level);
        }
    }
}

pub fn log_shutdown(
    entry: LogEntry,
    output: &broadcast::Sender<LogEntry>,
    log_file: &mut File,
    level: LogLevel,
) {
    if entry.level >= level {
        println!("{}", entry.to_console_line());
    }
    let _ = writeln!(log_file, "{}", entry.to_file_line());
    let _ = output.send(entry);
}

async fn trim(directory: &Path, offset: Duration) -> Result<(), String> {
    let input = directory.join("output.ts");
    let temp = directory.join("output.synced.tmp.ts");

    let out = Command::new("ffmpeg")
        .args(["-hide_banner", "-y", "-v", "warning", "-ss", &format!("{:.6}", offset.as_secs_f64()), "-i"])
        .arg(&input)
        .args(["-q:v", "2"])
        .arg(&temp)
        .output()
        .await
        .map_err(|e| format!("Failed to spawn ffmpeg: {e}"))?;

    if !out.status.success() || std::fs::metadata(&temp).map(|m| m.len()).unwrap_or(0) == 0 {
        let _ = std::fs::remove_file(&temp);
        return Err(String::from_utf8_lossy(&out.stderr).trim().to_owned());
    }

    std::fs::rename(&temp, &input).map_err(|e| {
        let _ = std::fs::remove_file(&temp);
        format!("Failed to replace output.ts: {e}")
    })
}
