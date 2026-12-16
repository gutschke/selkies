/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Text no key types, committed through the IBus of the desktop a directly driven Mutter runs.
//!
//! IBus takes an emoji picker's text under one bus name, and passes it to the input context that
//! has the focus: GNOME Shell's, which commits it over text-input to a Wayland window or to an
//! entry of its own, or that of a program that talks to IBus itself. The user's engine, input
//! source, clipboard, and selection have no part in it. Any program of the account may take the
//! name, so this opens no way to type that is not there already.
//!
//! The name belongs to IBus's own picker, which lets itself be replaced and waits for its turn, so
//! it is given back once no text has come for [`HOLD`].
//!
//! The Shell is on the daemon that wrote the address file last, and moves when another writes it,
//! whichever daemon holds IBus's name on the session bus. So the file decides, and its daemon has
//! to be on this desktop's session bus. Desktops of one account write the same file unless
//! `IBUS_ADDRESS_FILE` gives each its own, and their Shells then share one daemon, which commits to
//! the window focused last in any of them: nothing is sent while another Shell of the account runs.
//!
//! A key goes the long way to the program, through the Shell, IBus, and the engine, and text
//! handed to IBus would overtake it. [`commit`] waits for the Shell to have passed on the keys it
//! took in, then [`SETTLE`] for the engine, and returns once IBus has the text.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{LazyLock, Mutex, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::wayland::eiclient::character;
use zbus::export::futures_core::Stream;
use zbus::{Connection, Message, MessageStream, Variant, connection};

const DBUS: &str = "org.freedesktop.DBus";
const DBUS_PATH: &str = "/org/freedesktop/DBus";
const PICKER: &str = "org.freedesktop.IBus.Panel.Extension.Emoji";
const PICKER_PATH: &str = "/org/freedesktop/IBus/Panel/Extension/Emoji";
const PANEL_IFACE: &str = "org.freedesktop.IBus.Panel";
/// The daemon's stand-in for no context, the first it creates; text sent there is lost.
const NO_CONTEXT: &str = "/InputContext_1";
const REMOTE_DESKTOP: &str = "org.gnome.Mutter.RemoteDesktop";
const REMOTE_DESKTOP_PATH: &str = "/org/gnome/Mutter/RemoteDesktop";
/// `RequestName`: let others replace us, replace the owner, and do not queue.
const TAKE_NAME: u32 = 1 | 2 | 4;
/// `RequestName` answers that leave the name ours.
const OURS: [u32; 2] = [1, 4];

const CALL_TIMEOUT: Duration = Duration::from_secs(2);
/// What an engine may take for the last key before the text.
const SETTLE: Duration = Duration::from_millis(10);
/// How long the name is kept after a text, for the next.
const HOLD: Duration = Duration::from_secs(2);
/// Bytes per commit: the text reaches a Wayland client in one message of at most 4096.
const PIECE: usize = 1000;
/// The focus changes and cursor moves kept while nobody reads them.
const QUEUE: std::num::NonZeroUsize = std::num::NonZeroUsize::new(4096).unwrap();

type Request = (String, mpsc::SyncSender<Result<(), String>>);

/// Commit `text` to whatever has the focus, behind the keys the host took in before. On `Err`
/// nothing of it was sent. Blocking.
pub(crate) fn commit(text: &str) -> Result<(), String> {
    static WORKER: LazyLock<Mutex<mpsc::Sender<Request>>> = LazyLock::new(|| {
        let (tx, rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("pf-ibus".into())
            .spawn(move || serve(&rx))
            .expect("spawn the IBus thread");
        Mutex::new(tx)
    });
    let (reply, answer) = mpsc::sync_channel(1);
    WORKER
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .send((text.to_string(), reply))
        .map_err(|_| "the IBus thread ended")?;
    answer.recv().map_err(|_| "the IBus thread ended")?
}

fn serve(requests: &mpsc::Receiver<Request>) {
    let mut desktop = None;
    loop {
        let held = desktop.as_ref().is_some_and(|d: &Desktop| d.ibus.held);
        let request = if held {
            requests.recv_timeout(HOLD)
        } else {
            requests
                .recv()
                .map_err(|_| mpsc::RecvTimeoutError::Disconnected)
        };
        match request {
            Ok((text, reply)) => {
                let _ = reply.send(zbus::block_on(commit_on(&mut desktop, &text)));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(d) = &mut desktop
                    && zbus::block_on(d.ibus.let_go()).is_err()
                {
                    desktop = None;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// The connections are kept from one text to the next; a failure with old ones, as after IBus
/// was restarted, is tried once more with new ones.
async fn commit_on(desktop: &mut Option<Desktop>, text: &str) -> Result<(), String> {
    if desktop.as_ref().is_some_and(Desktop::left) {
        *desktop = None;
    }
    if let Some(d) = desktop {
        match d.commit(text).await {
            Err(Failure::Broken(_)) => *desktop = None,
            done => return done.map_err(String::from),
        }
    }
    let mut d = Desktop::open().await?;
    let done = d.commit(text).await;
    if !matches!(done, Err(Failure::Broken(_))) {
        *desktop = Some(d);
    }
    done.map_err(String::from)
}

/// Why a text was not sent.
#[derive(Debug, PartialEq)]
enum Failure {
    /// The connection does not answer.
    Broken(String),
    /// The desktop has no place for it now.
    Refused(&'static str),
}

impl From<zbus::Error> for Failure {
    fn from(e: zbus::Error) -> Self {
        Self::Broken(e.to_string())
    }
}

impl From<Failure> for String {
    fn from(f: Failure) -> Self {
        match f {
            Failure::Broken(e) => format!("IBus: {e}"),
            Failure::Refused(why) => why.into(),
        }
    }
}

struct Desktop {
    session: Connection,
    ibus: IBus,
    /// The process that takes the input: GNOME Shell.
    shell: u32,
    /// Where the address of `ibus` was found.
    file: PathBuf,
    address: String,
}

impl Desktop {
    async fn open() -> Result<Self, String> {
        let session = connection::Builder::session()
            .method_timeout(CALL_TIMEOUT)
            .build()
            .await
            .map_err(|e| format!("session bus: {e}"))?;
        let shell = pid_of(&session, REMOTE_DESKTOP)
            .await
            .map_err(|e| format!("Mutter: {e}"))?;
        let (file, address) = match std::env::var_os("IBUS_ADDRESS_FILE") {
            Some(file) => {
                let file = PathBuf::from(file);
                let (address, pid) = address_in(&file).ok_or("no IBus runs in the desktop")?;
                if !pids_on(&session).await.contains(&pid) {
                    return Err("the IBus that left its address is not this desktop's".into());
                }
                (file, address)
            }
            None => {
                let dir = address_dir().ok_or("no home directory")?;
                address_of(&dir, &pids_on(&session).await)?
            }
        };
        let ibus = IBus::connect(connection::Builder::address(address.as_str()))
            .await
            .map_err(|e| format!("IBus: {e}"))?;
        Ok(Self {
            session,
            ibus,
            shell,
            file,
            address,
        })
    }

    /// Whether another daemon has left its address since, to which the Shell moves.
    fn left(&self) -> bool {
        address_in(&self.file).is_none_or(|(address, _)| address != self.address)
    }

    async fn commit(&mut self, text: &str) -> Result<(), Failure> {
        if std::env::var_os("IBUS_ADDRESS_FILE").is_none()
            && another_shell(Path::new("/proc"), self.shell)
        {
            return Err(Failure::Refused(
                "another desktop of this account shares its IBus",
            ));
        }
        self.ibus.take().await?;
        // Mutter hands a key from its input thread to its main loop, which answers this property
        // as well: the first answer may come ahead of a key taken in, the second cannot.
        for _ in 0..2 {
            self.session
                .call_method(
                    Some(REMOTE_DESKTOP),
                    REMOTE_DESKTOP_PATH,
                    Some("org.freedesktop.DBus.Properties"),
                    "Get",
                    &(REMOTE_DESKTOP, "SupportedDeviceTypes"),
                )
                .await?;
        }
        self.ibus.round_trip().await?;
        std::thread::sleep(SETTLE);
        self.ibus.commit(text).await
    }
}

/// The directory IBus daemons leave their addresses in, one file per display.
fn address_dir() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".config")))
        .map(|config| config.join("ibus/bus"))
}

/// The address `file` holds, and the process ID of the daemon that wrote it.
fn address_in(file: &Path) -> Option<(String, u32)> {
    let text = std::fs::read_to_string(file).ok()?;
    let value = |key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix('='))
    };
    Some((
        value("IBUS_ADDRESS")?.to_string(),
        value("IBUS_DAEMON_PID")?.trim().parse().ok()?,
    ))
}

/// The one file in `dir` a daemon among `pids` wrote, and the address in it.
fn address_of(dir: &Path, pids: &HashSet<u32>) -> Result<(PathBuf, String), &'static str> {
    let mut found = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let (address, pid) = address_in(&entry.path())?;
            pids.contains(&pid).then(|| (entry.path(), address))
        });
    let first = found.next().ok_or("no IBus runs in the desktop")?;
    match found.next() {
        None => Ok(first),
        Some(_) => Err("the desktop has more than one IBus address"),
    }
}

async fn pid_of(bus: &Connection, name: &str) -> zbus::Result<u32> {
    bus.call_method(
        Some(DBUS),
        DBUS_PATH,
        Some(DBUS),
        "GetConnectionUnixProcessID",
        &(name,),
    )
    .await?
    .body()
    .deserialize()
}

/// The processes with a connection to `bus`.
async fn pids_on(bus: &Connection) -> HashSet<u32> {
    let names: Vec<String> = match bus
        .call_method(Some(DBUS), DBUS_PATH, Some(DBUS), "ListNames", &())
        .await
    {
        Ok(reply) => reply.body().deserialize().unwrap_or_default(),
        Err(_) => Vec::new(),
    };
    let mut pids = HashSet::new();
    for name in names.iter().filter(|n| n.starts_with(':')) {
        // A program may leave between the two calls.
        if let Ok(pid) = pid_of(bus, name).await {
            pids.insert(pid);
        }
    }
    pids
}

/// Whether the account runs a GNOME Shell besides the process `shell`, as `proc` tells it.
fn another_shell(proc: &Path, shell: u32) -> bool {
    let uid = unsafe { libc::getuid() }.to_string();
    let others = std::fs::read_dir(proc).into_iter().flatten().flatten();
    others
        .filter(|entry| {
            let pid = entry.file_name().to_str().and_then(|n| n.parse().ok());
            pid.is_some_and(|pid: u32| pid != shell)
        })
        .any(|entry| {
            // Not the directory's owner: it is root for a Shell with a file capability.
            let status = std::fs::read_to_string(entry.path().join("status")).unwrap_or_default();
            let value = |key: &str| status.lines().find_map(|l| l.strip_prefix(key));
            value("Name:").is_some_and(|n| n.trim() == "gnome-shell")
                && value("Uid:").and_then(|u| u.split_whitespace().next()) == Some(uid.as_str())
        })
}

/// A connection to the desktop's IBus as its emoji picker.
struct IBus {
    conn: Connection,
    stream: MessageStream,
    /// The name is ours, as far as was heard.
    held: bool,
    /// An input context has the focus.
    focused: bool,
}

impl IBus {
    async fn connect(to: connection::Builder<'_>) -> zbus::Result<Self> {
        let conn = to.method_timeout(CALL_TIMEOUT).build().await?;
        let mut stream = MessageStream::from(&conn);
        stream.set_max_queued(QUEUE);
        Ok(Self {
            conn,
            stream,
            held: false,
            focused: false,
        })
    }

    async fn call<A, R>(&self, method: &str, args: &A) -> zbus::Result<R>
    where
        A: serde::Serialize + zbus::zvariant::DynamicType,
        R: serde::de::DeserializeOwned + zbus::zvariant::Type,
    {
        self.conn
            .call_method(Some(DBUS), DBUS_PATH, Some(DBUS), method, args)
            .await?
            .body()
            .deserialize()
    }

    /// Own the picker's name, and learn what has the focus, which the daemon says right after it
    /// gave the name.
    async fn take(&mut self) -> Result<(), Failure> {
        self.listen();
        let answer: u32 = self.call("RequestName", &(PICKER, TAKE_NAME)).await?;
        self.held = OURS.contains(&answer);
        if !self.held {
            return Err(Failure::Refused(
                "another program is IBus's emoji picker and does not step aside",
            ));
        }
        self.round_trip().await?;
        if self.focused {
            Ok(())
        } else {
            Err(Failure::Refused(
                "nothing with the focus takes input-method text",
            ))
        }
    }

    /// Wait until the daemon has gone through what was sent before, and take in what it said.
    async fn round_trip(&mut self) -> zbus::Result<()> {
        let _: bool = self.call("NameHasOwner", &(PICKER,)).await?;
        self.listen();
        Ok(())
    }

    async fn commit(&mut self, text: &str) -> Result<(), Failure> {
        if !self.held || !self.focused {
            return Err(Failure::Refused("the focus moved before the text was sent"));
        }
        for (i, piece) in pieces(text).enumerate() {
            let sent = self
                .conn
                .emit_signal(
                    None::<&str>,
                    PICKER_PATH,
                    PANEL_IFACE,
                    "CommitText",
                    &(ibus_text(piece),),
                )
                .await;
            // Once a piece is out the text counts as sent: typing it again would double it.
            match sent {
                Err(e) if i == 0 => return Err(e.into()),
                Err(_) => break,
                Ok(()) => {}
            }
        }
        let _ = self.round_trip().await;
        Ok(())
    }

    async fn let_go(&mut self) -> zbus::Result<()> {
        self.held = false;
        self.focused = false;
        let _: u32 = self.call("ReleaseName", &(PICKER,)).await?;
        self.listen();
        Ok(())
    }

    /// Take in what the daemon has said so far.
    fn listen(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        while let Poll::Ready(Some(Ok(message))) = Pin::new(&mut self.stream).poll_next(&mut cx) {
            self.heard(&message);
        }
    }

    fn heard(&mut self, message: &Message) {
        let header = message.header();
        match header.member().map(|m| m.as_str()) {
            Some("FocusIn") => {
                self.focused = message
                    .body()
                    .deserialize::<zbus::ObjectPath<'_>>()
                    .is_ok_and(|path| !path.ends_with(NO_CONTEXT));
            }
            Some("FocusOut") => self.focused = false,
            Some("NameLost")
                if message
                    .body()
                    .deserialize::<&str>()
                    .is_ok_and(|n| n == PICKER) =>
            {
                self.held = false;
                self.focused = false;
            }
            _ => {}
        }
    }
}

/// `text` as IBus serializes its `IBusText`: type name, attachments, text, and attributes.
fn ibus_text(text: &str) -> Variant<'_> {
    let none = || std::collections::HashMap::<&str, Variant<'_>>::new();
    let attributes = Variant::new(("IBusAttrList", none(), Vec::<Variant<'_>>::new()));
    Variant::new(("IBusText", none(), text, attributes))
}

/// The characters, by keysym, in runs of text to commit, and of those that stay keys, with `None`
/// for their text: Return, Tab, and others that do something rather than insert a character.
pub(crate) fn runs(keysyms: &[u32]) -> impl Iterator<Item = (Option<String>, &[u32])> {
    let inserted = |k: &u32| char::from_u32(character(*k)).filter(|c| !c.is_control());
    keysyms
        .chunk_by(move |a, b| inserted(a).is_some() == inserted(b).is_some())
        .map(move |run| (run.iter().map(inserted).collect(), run))
}

/// `text` in parts of at most [`PIECE`] bytes.
fn pieces(mut text: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        let end = (0..=text.len().min(PIECE)).rfind(|i| text.is_char_boundary(*i))?;
        let (piece, rest) = text.split_at(end);
        text = rest;
        (!piece.is_empty()).then_some(piece)
    })
}

#[cfg(test)]
#[path = "ibuscommit_tests.rs"]
mod tests;
