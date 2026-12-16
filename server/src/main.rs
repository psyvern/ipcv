mod executor;
mod gui;
mod logs;
mod sync;

pub(crate) use crate::logs::*;
use crate::sync::{SyncState, log_shutdown};
use clap::Parser;
use colored::Colorize;
use crossterm::event::EventStream;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use futures::SinkExt;
use futures::StreamExt;
use futures::channel::mpsc::UnboundedReceiver;
use indexmap::IndexMap;
use jiff::ZonedDateTime;
use jiff::civil::DateTime;
use library::TermMode;
use library::is_closing_key;
use library::messages::ClientMessage;
use library::messages::ServerMessage;
use library::messages::{BinCodec, ClientInitialMessage};
use library::threads::{StderrMessage, stderr_stream, stdout_stream};
use library::{CustomSender, LogLine};
use library::{LogLevel, MapSender};
use send_ctrlc::tokio::InterruptibleChild;
use send_ctrlc::{Interruptible, InterruptibleCommand};
use std::io::Write;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{fs::File, net::IpAddr, path::PathBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::runtime::Runtime;
use tokio::sync::broadcast;
use tokio::task::{JoinHandle, JoinSet};
use tokio::{net::UdpSocket, select};
use tokio_util::codec::FramedRead;
use tokio_util::udp::UdpFramed;

fn default_interface() -> Ipv4Addr {
    #[cfg(windows)]
    if let Ok(sock) = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
        && sock.connect(("8.8.8.8", 80)).is_ok()
        && let Ok(SocketAddr::V4(addr)) = sock.local_addr()
    {
        return *addr.ip();
    }

    Ipv4Addr::UNSPECIFIED
}

#[derive(Debug, Clone, Parser)]
pub struct Args {
    /// Multicast group to join
    #[arg(long, short, default_value = "224.1.1.1")]
    group: IpAddr,
    /// Local IPv4 interface to bind for multicast.
    /// On Windows, defaults to the local IPv4 address of the default-route adapter;
    /// on other platforms, defaults to 0.0.0.0.
    #[arg(long, short = 'i', default_value_t = default_interface())]
    interface: Ipv4Addr,
    /// Communication port (must be the same in clients)
    #[arg(long, short, default_value_t = 5007)]
    port: u16,
    /// Communication port for TCP stream
    #[arg(long, short, default_value_t = 5008)]
    tcp_port: u16,
    /// How many ports for UDP streams
    #[arg(long, default_value_t = 10)]
    udp_ports: u8,
    /// Interval between updates from clients
    #[arg(long, short, value_parser = humantime::parse_duration, default_value = "5s")]
    update_interval: Duration,
    /// Log additional data
    #[arg(long, short)]
    debug: bool,
    /// Output directory
    #[arg(long, short, default_value = "output")]
    output: PathBuf,
    /// Log level of the command line
    #[arg(long, short, default_value_t = LogLevel::Info)]
    level: LogLevel,
    /// Enable Terminal User Interface (TUI) alongside the GUI
    #[arg(long)]
    pub tui: bool,
    /// Maximum sync timeout after the first client sends its first frame
    #[arg(long, value_parser = humantime::parse_duration, default_value = "1m")]
    sync_timeout: Duration,
}

#[derive(Debug)]
enum ClientStatus {
    Connected {
        sender: tokio::sync::mpsc::Sender<InfraThreadMessage>,
        port: u16,
        directory: PathBuf,
        log_file: File,
    },
    Waiting,
}

#[derive(Debug)]
struct ClientInfo {
    name: String,
    port: u16,
    time: DateTime,
    status: ClientStatus,
}

struct ClientData {
    address: SocketAddr,
    udp_port: u16,
    directory: PathBuf,
}

enum InfraThreadMessage {
    Close,
}

struct FFmpegThread {
    command: InterruptibleChild,
    stdout: JoinHandle<broadcast::Sender<LogEntry>>,
    stderr: JoinHandle<()>,
}

impl FFmpegThread {
    fn new(address: SocketAddr, directory: &Path, output: broadcast::Sender<LogEntry>) -> Self {
        let mut command = build_ffmpeg_command(address.port(), directory);

        let stdout = {
            let output = output.clone();
            let stdout = command.stdout.take().unwrap();
            tokio::spawn(async move {
                let mut s = Box::pin(stdout_stream(stdout));

                while let Some(x) = s.next().await {
                    match x {
                        Ok((width, height, data)) => {
                            let _ = output.send(LogEntry::trace(
                                address.ip(),
                                LogMessage::Frame {
                                    width,
                                    height,
                                    data: data.into(),
                                },
                            ));
                        }
                        Err(e) => {
                            if e.kind() != std::io::ErrorKind::UnexpectedEof {
                                println!("{e:#?}");
                            }
                        }
                    }
                }

                output
            })
        };
        let stderr = {
            let stderr = command.stderr.take().unwrap();
            tokio::spawn(async move {
                let mut s = Box::pin(stderr_stream(stderr));

                while let Some(x) = s.next().await {
                    match x {
                        Ok(StderrMessage::Log(LogLine {
                            level,
                            parts,
                            message,
                        })) => {
                            let _ = output.send(LogEntry::new(
                                level,
                                address.ip(),
                                LogMessage::FFmpeg {
                                    parts,
                                    message,
                                    origin: Origin::Local,
                                },
                            ));
                        }
                        Ok(StderrMessage::Progress(progress)) => {
                            let _ = output.send(LogEntry::trace(
                                address.ip(),
                                LogMessage::Progress(progress),
                            ));
                        }
                        Err(e) => {
                            if e.kind() != std::io::ErrorKind::UnexpectedEof {
                                println!("{e:#?}");
                            }
                        }
                    }
                }
            })
        };

        Self {
            command,
            stdout,
            stderr,
        }
    }

    async fn close(self) -> broadcast::Sender<LogEntry> {
        command_terminate_then_kill(self.command).await;
        self.stderr.await.unwrap();
        self.stdout.await.unwrap()
    }
}

fn build_ffmpeg_command(port: u16, directory: &Path) -> InterruptibleChild {
    let ts_file = directory.join("output.ts");

    Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "level+info"])
        .args(["-nostats", "-stats_period", "1", "-progress", "pipe:2"])
        .args([
            // "-probesize",
            // "100000",
            "-analyzeduration",
            "1000000",
            "-fflags",
            "nobuffer",
            "-flags",
            "low_delay",
            "-re",
            "-i",
        ])
        .arg(format!("udp://0.0.0.0:{}", port))
        .args(["-q:v", "2"])
        .arg(ts_file)
        .args(["-vf", "scale=-1:270,transpose=1,transpose=1"])
        .args([
            "-r",
            "1",
            "-f",
            "image2pipe",
            "-vcodec",
            "bmp",
            "-pix_fmt",
            "bgra",
            "pipe:1",
        ])
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn_interruptible()
        .unwrap()
}

async fn command_terminate_then_kill(mut command: InterruptibleChild) -> std::io::Result<()> {
    command.terminate()?;

    // TODO: temporary fix for block
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(2) {
        match command.try_wait() {
            Err(_) | Ok(Some(_)) => return Ok(()),
            _ => {}
        }
    }

    command.kill().await
}

async fn connection_thread(
    client: ClientData,
    settings: Args,
    mut input: tokio::sync::mpsc::Receiver<InfraThreadMessage>,
    stream: TcpStream,
    mut socket: impl CustomSender<ServerMessage>,
    output: broadcast::Sender<LogEntry>,
) -> std::io::Result<()> {
    let mut reader = FramedRead::new(stream, BinCodec::decoder());

    let mut interval = tokio::time::interval(settings.update_interval * 10);
    interval.tick().await;
    let mut interval_2 = tokio::time::interval(settings.update_interval * 5);
    interval_2.tick().await;

    let ffmpeg = FFmpegThread::new(
        (client.address.ip(), client.udp_port).into(),
        &client.directory,
        output.clone(),
    );

    loop {
        select! {
            Some(message) = input.recv() => {
                match message {
                    InfraThreadMessage::Close => {
                        break;
                    }
                }
            }
            _ = interval.tick() => {
                // println!("Client not sending anything, closing...");
                // break;
            }
            _ = interval_2.tick() => {
                let _ = socket.send(ServerMessage::Heartbeat).await;
            }
            msg = reader.next() => {
                match msg {
                    Some(Ok(ClientMessage::Log(LogLine { level, parts, message }))) => {
                        let _ = output.send(LogEntry::new(level, client.address.ip(), LogMessage::FFmpeg { parts, message, origin: Origin::Remote }));
                    }
                    Some(Ok(ClientMessage::Progress(message))) => {
                        let _ = output.send(LogEntry::trace(client.address.ip(), LogMessage::Progress(message)));
                    }
                    Some(Ok(ClientMessage::Close)) | None => break,
                    Some(Err(e)) => {
                        let _ = output.send(LogEntry::warning(
                            client.address.ip(),
                            format!("Failed to receive/decode TCP message: {e}"),
                        ));
                    }
                }
            }
        }
    }

    ffmpeg.close().await;
    Ok(())
}

async fn loop_iteration(
    settings: &Args,
    clients: &mut IndexMap<IpAddr, ClientInfo>,
    recently_denied: &mut std::collections::HashMap<IpAddr, u16>,
    join_set: &mut JoinSet<IpAddr>,
    sync: &mut SyncState,
    data_socket: &Arc<UdpSocket>,
    listener: &mut TcpListener,
    log_input: &mut broadcast::Receiver<LogEntry>,
    log_file: &mut File,
    output: &mut broadcast::Sender<LogEntry>,
    gui_rx: &mut UnboundedReceiver<InterfaceMessage>,
) -> Option<bool> {
    let mut data_socket_2 = UdpFramed::new(
        data_socket.clone(),
        BinCodec::<ClientInitialMessage, ServerMessage>::default(),
    );

    let pending_deadline = sync.pending_deadline();

    select! {
        Ok(entry) = log_input.recv() => {
            if entry.level >= settings.level {
                println!("{}", entry.to_console_line());
            }

            match entry.address {
                Some(address) => {
                    if let Some(client) = clients.get_mut(&address)
                        && let ClientStatus::Connected { log_file, directory, .. } = &mut client.status {
                        let _ = writeln!(log_file, "{}", entry.to_file_line());
                        if matches!(entry.message, LogMessage::Frame { .. })
                            && let Some(sync_entry) = sync.on_frame(address, directory)
                        {
                            let _ = output.send(sync_entry);
                        }
                    }
                    if entry.level >= LogLevel::Warning {
                        let _ = writeln!(log_file, "[{address}] {}", entry.to_file_line());
                    }
                },
                None => {
                    let _ = writeln!(log_file, "{}", entry.to_file_line());
                },
            }
        }
        _ = async {
            match pending_deadline {
                Some(d) => tokio::time::sleep_until(d.into()).await,
                None => std::future::pending().await,
            }
        } => {
            let _ = output.send(sync.on_timer_expired());
        }
        Ok(cmd) = gui_rx.recv() => {
            match cmd {
                InterfaceMessage::SetSyncTimeout(_) => {}
                InterfaceMessage::DisconnectClient(address) => {
                    if let Some(client) = clients.get_mut(&address)
                        && let ClientStatus::Connected { sender, directory, .. } = &client.status {
                            let msg = ServerMessage::Close { force: false };
                            let _ = data_socket_2.send((msg, (address, client.port).into())).await;
                            let _ = sender.send(InfraThreadMessage::Close).await;

                            sync.on_disconnected(address, directory);
                            client.status = ClientStatus::Waiting;

                            let _ = output.send(LogEntry::info(address, LogMessage::Disconnected));
                        }
                }
                InterfaceMessage::AllowClient(address) => {
                    if let Some(port) = recently_denied.remove(&address) {
                        let _ = data_socket_2.send((ServerMessage::Allow, (address, port).into())).await;
                    }
                }
                InterfaceMessage::DenyClient(address) => {
                    if let Some (client) = clients.shift_remove(&address){
                        let msg = ServerMessage::Close { force: true };
                        let _ = data_socket_2.send((msg, (address, client.port).into())).await;
                        recently_denied.insert(address, client.port);
                        let _ = output.send(LogEntry::info(address, LogMessage::Denied));
                    }
                }
                InterfaceMessage::AcceptClient(address) => {
                    let Some(udp_port) = ((settings.port + 1)..(settings.port + 1 + settings.udp_ports as u16))
                        .find(|port| !clients.iter().any(|(_, x)| matches!(x.status, ClientStatus::Connected { port: x, .. } if x == *port)))
                     else {
                            eprintln!("No UDP port left for {address}");
                            return None;
                        };

                    if let Some(client) = clients.get_mut(&address) {

                        if let Err(e) = data_socket_2.send((
                            ServerMessage::Open { tcp_port: settings.tcp_port , udp_port, interval: settings.update_interval },
                            (address, client.port).into(),
                        )).await {
                            eprintln!("Cannot send Open to {address}: {e}");
                            return None;
                        }

                        let (infra_thread_tx, infra_thread_rx) = tokio::sync::mpsc::channel(10);
                        let directory = settings.output.join(format!(
                            "{} - {}",
                            ZonedDateTime::now().strftime("%Y-%m-%d %H-%M-%S"),
                            client.name,
                        ));
                        std::fs::create_dir(&directory);

                        {
                            //let mut denied = false;
                            let settings = settings.clone();

                            let stream = match tokio::time::timeout(Duration::from_secs(5), listener.accept()).await {
                                Ok(Ok((stream, _))) => stream,
                                Ok(Err(e)) => {
                                    eprintln!("Accept failed: {e}");
                                    return None;
                                }
                                Err(_) => {
                                    clients.shift_remove(&address);
                                    let _ = output.send(LogEntry::info(address, LogMessage::Denied));
                                    return None;
                                }
                            };

                            let socket = data_socket.clone();
                            let output = output.clone();
                            let address = SocketAddr::from((address, client.port));
                            let client_data = ClientData {
                                address,
                                udp_port,
                                directory: directory.clone(),
                            };

                            let socket = MapSender::new(
                                UdpFramed::new(socket, BinCodec::encoder()),
                                move |x| (x, address),
                            );

                            join_set.spawn(async move {
                                if let Err(e) = connection_thread(client_data, settings, infra_thread_rx, stream, socket, output).await {
                                    eprintln!("{e}");
                                };
                                address.ip()
                            });

                        }

                        let _ = output.send(LogEntry::info(address, LogMessage::Accepted));
                        if let Some(warn) = sync.on_accepted(address, directory.clone()) {
                            let _ = output.send(warn);
                        }

                        client.status = ClientStatus::Connected {
                            sender: infra_thread_tx,
                            port: udp_port,
                            log_file: File::create(directory.join("output.log")).unwrap(),
                            directory,
                        };
                    }
                }
                InterfaceMessage::OpenFolder(address) => {
                    match address {
                        Some(address) => {
                            if let Some(ClientStatus::Connected { directory, ..}) = clients.get(&address).map(|x| &x.status)
                                && let Err(e) = open::that_detached(directory) {
                                eprintln!("Cannot open folder: {e}");
                            }
                        }
                        None => if let Err(e) = open::that_detached(&settings.output) {
                            eprintln!("Cannot open folder: {e}");
                        }
                    }
                }
                InterfaceMessage::Shutdown { force } => {
                    return Some(force);
                }
            }
        }
        Some(result) = StreamExt::next(&mut data_socket_2) => {
            match result {
                Ok((ClientInitialMessage { port, name }, address)) => {
                    let address = address.ip();

                    if !clients.contains_key(&address) {
                        if let Some(denied_port) = recently_denied.get_mut(&address) {
                            *denied_port = port;
                            let msg = ServerMessage::Close { force: true };
                            let _ = data_socket_2.send((msg, (address, port).into())).await;
                            return None;
                        }
                        let _ = output.send(LogEntry::info(address, LogMessage::Connected { name: name.clone() }));

                        let info = ClientInfo {
                            name,
                            port,
                            time: ZonedDateTime::now().into(),
                            status: ClientStatus::Waiting,
                        };
                        clients.insert(address, info);
                    }
                }
                Err(e) => {
                    let _ = output.send(LogEntry::warning(
                        None,
                        format!("Failed to receive/decode UDP packet: {e}"),
                    ));
                }
            }
        }
        Some(x) = join_set.join_next() => {
            if let Ok(address) = x
                && let Some(info) = clients.shift_remove(&address) {
                    if let ClientStatus::Connected { directory, .. } = info.status {
                        sync.on_disconnected(address, &directory);
                    }
                    let _ = output.send(LogEntry::info(address, LogMessage::Denied));
                }
        }
        else => return None,
    }

    None
}

pub async fn server_loop(
    args: Args,
    mut log_input: broadcast::Receiver<LogEntry>,
    output: &mut broadcast::Sender<LogEntry>,
    mut gui_rx: UnboundedReceiver<InterfaceMessage>,
) -> std::io::Result<()> {
    let stdin = std::io::stdin();
    let old_term = if args.tui {
        Some(TermMode::new(stdin)?)
    } else {
        None
    };

    let mut log_file = File::create(args.output.join("output.log"))?;

    let sync_timeout = loop {
        match gui_rx.recv().await {
            Ok(InterfaceMessage::SetSyncTimeout(timeout)) => break timeout,
            Ok(InterfaceMessage::Shutdown { .. }) | Err(_) => return Ok(()),
            Ok(_) => {}
        }
    };
    let mut sync = SyncState::new(sync_timeout);

    let socket =
        Arc::new(UdpSocket::bind((library::unspecified_from(args.group), args.port)).await?);
    match args.group {
        IpAddr::V4(address) => socket.join_multicast_v4(address, args.interface),
        IpAddr::V6(address) => socket.join_multicast_v6(&address, 0),
    }?;

    let mut clients = IndexMap::new();
    let mut recently_denied = std::collections::HashMap::new();
    let mut join_set = JoinSet::new();
    let mut listener =
        TcpListener::bind((library::unspecified_from(args.group), args.tcp_port)).await?;

    let mut socket_2 = UdpFramed::new(socket.clone(), BinCodec::encoder());

    loop {
        let force = loop_iteration(
            &args,
            &mut clients,
            &mut recently_denied,
            &mut join_set,
            &mut sync,
            &socket,
            &mut listener,
            &mut log_input,
            &mut log_file,
            output,
            &mut gui_rx,
        )
        .await;

        if let Some(force) = force {
            let synced_count = sync.synced_count();
            if synced_count > 0 {
                log_shutdown(
                    LogEntry::info(None, LogMessage::Syncing(synced_count)),
                    output,
                    &mut log_file,
                    args.level,
                );
            }

            for (address, info) in clients {
                if let ClientStatus::Connected { sender, .. } = info.status {
                    let _ = socket_2
                        .send((ServerMessage::Close { force }, (address, info.port).into()))
                        .await;
                    let _ = sender.send(InfraThreadMessage::Close).await;
                }
            }

            join_set.join_all().await;
            sync.sync_on_shutdown(output, &mut log_file, args.level).await;
            break;
        }
    }

    if let Some(old_term) = old_term {
        drop(old_term);
    }

    Ok(())
}

fn map_key(event: KeyEvent) -> Option<InterfaceMessage> {
    match event {
        KeyEvent {
            code: KeyCode::Char('q'),
            modifiers: KeyModifiers::NONE,
            ..
        } => Some(InterfaceMessage::Shutdown { force: false }),
        KeyEvent {
            code: KeyCode::Char('Q'),
            modifiers: KeyModifiers::SHIFT,
            ..
        } => Some(InterfaceMessage::Shutdown { force: true }),
        x if is_closing_key(x) => Some(InterfaceMessage::Shutdown { force: false }),
        _ => None,
    }
}

fn main() -> iced::Result {
    let mut args = Args::parse();
    println!("{args:?}");

    let default_sync_timeout = args.sync_timeout;

    args.output = args.output.join(
        ZonedDateTime::now()
            .strftime("%Y-%m-%d %H-%M-%S")
            .to_string(),
    );

    std::fs::create_dir_all(&args.output).unwrap();

    let (gui_tx, gui_rx) = futures::channel::mpsc::unbounded();
    let (mut server_tx, server_rx) = broadcast::channel(256);

    let runtime = Runtime::new().unwrap();

    if args.tui {
        let gui_tx = gui_tx.clone();
        runtime.spawn(
            EventStream::new()
                .filter_map(|x| async move {
                    match x {
                        Ok(crossterm::event::Event::Key(x)) => map_key(x),
                        _ => None,
                    }
                })
                .map(Ok)
                .forward(gui_tx),
        );
    }

    {
        let server_rx = server_rx.resubscribe();
        runtime.spawn(async move {
            let s_result = server_loop(args, server_rx, &mut server_tx, gui_rx).await;
            if let Err(e) = s_result {
                eprintln!("Server error: {}", e);
            }
            let ms_err = server_tx.send(LogEntry::info(None, LogMessage::Stopped));
            if let Err(ms_err) = ms_err {
                eprintln!("Close Server Event message send errro: {}", ms_err);
            }
        });
    }

    let _guard = runtime.enter();

    gui::run(gui_tx, server_rx, default_sync_timeout)?;

    Ok(())
}

#[derive(Debug, Clone)]
pub enum InterfaceMessage {
    SetSyncTimeout(Duration),
    AcceptClient(IpAddr),
    DisconnectClient(IpAddr),
    AllowClient(IpAddr),
    DenyClient(IpAddr),
    OpenFolder(Option<IpAddr>),
    Shutdown { force: bool },
}
