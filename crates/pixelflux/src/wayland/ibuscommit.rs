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
//! handed to IBus would overtake it. A busy Shell keeps a key for an entry of its own until it
//! draws its next frame, while it goes on answering D-Bus. So a [`MARKS`] key follows the keys: the
//! picker registers it with the engine as IBus's own shortcuts are, and the engine, instead of
//! passing it on, tells the picker, which then knows the keys before it to be through. With an
//! engine that does not tell, [`Desk::settle`] waits for what can be asked and guesses the rest.
//!
//! A shortcut makes the daemon pass every key no engine took to the picker, and wait for its
//! answer, until the picker ends that, so [`Ear`] does both whenever it is told, for the user's
//! own shortcuts too, which have no effect while the name is ours.
//!
//! Keys, buttons, and scrolling wait behind a text, so it has [`LIMIT`] for everything, and what
//! was not sent by then never is: the caller has typed in its place what it can.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, mpsc};
use std::task::Poll;
use std::time::{Duration, Instant};

use crate::wayland::eiclient::character;
use zbus::export::futures_core::Stream;
use zbus::message::Type;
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
/// `RequestName` answers that leave the name ours: it is now, or was already.
const OURS: [u32; 2] = [1, 4];

/// Keys, by keysym, that follow the typed ones: XF86Finance, XF86Shop, XF86Game, and XF86DOS, which
/// every layout has, nothing uses, and no engine takes for a part of its input. Each text takes the
/// next, so that one that comes late is not taken for that of another text.
pub(crate) const MARKS: [u32; 4] = [0x1008_FF3C, 0x1008_FF36, 0x1008_FF5E, 0x1008_FF5A];
/// The name a mark is registered under, with its place in [`MARKS`] behind it.
const MARK: &str = "pixelflux-mark-";

/// What a text may take before it is given up, the wait behind the keys included, and for a long
/// one each of its pieces.
pub(crate) const LIMIT: Duration = Duration::from_millis(1500);
/// What the daemon, which waits for nobody, may take for an answer.
const ANSWER: Duration = Duration::from_millis(500);
/// What a mark may take; a Shell busy for longer is not told from an engine that tells nothing.
const FOLLOW: Duration = Duration::from_secs(1);
/// What an engine that does not tell may take for the last key before the text.
const SETTLE: Duration = Duration::from_millis(10);
/// How long texts are refused unasked after one ran out of time.
const REST: Duration = Duration::from_secs(3);
/// How long the name is kept after a text, for the next.
const HOLD: Duration = Duration::from_secs(2);
/// Bytes per commit, as many as text-input allows in one.
const PIECE: usize = 4000;
/// The messages kept until [`Ear`] is run again.
const QUEUE: std::num::NonZeroUsize = std::num::NonZeroUsize::new(4096).unwrap();

struct Request {
    text: String,
    marks: Vec<u32>,
    until: Instant,
    reply: mpsc::SyncSender<Result<(), String>>,
}

/// Commit `text` to whatever has the focus, behind the keys the host took in before; `marks` are
/// the keys (evdev) its layout has for [`MARKS`], if it has them. On `Err` nothing of it was sent,
/// nor will be. Blocking, about until `until`.
pub(crate) fn commit(text: &str, marks: Vec<u32>, until: Instant) -> Result<(), String> {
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
        .send(Request {
            text: text.to_string(),
            marks,
            until,
            reply,
        })
        .map_err(|_| "the IBus thread ended")?;
    answer.recv().map_err(|_| "the IBus thread ended")?
}

fn serve(requests: &mpsc::Receiver<Request>) {
    let mut desktop = None;
    let mut rest: Option<Instant> = None;
    loop {
        let held = desktop
            .as_ref()
            .is_some_and(|d: &Desktop| d.ibus.heard().held);
        let request = if held {
            requests.recv_timeout(HOLD)
        } else {
            requests
                .recv()
                .map_err(|_| mpsc::RecvTimeoutError::Disconnected)
        };
        match request {
            Ok(request) => {
                let done = if rest.is_some_and(|rest| Instant::now() < rest) {
                    Err(Failure::Refused("the desktop did not answer just now"))
                } else {
                    commit_on(&mut desktop, &request)
                };
                if done == Err(Failure::Late) {
                    // What it still has to answer must not be taken for the answer to another.
                    desktop = None;
                    rest = Some(Instant::now() + REST);
                }
                let _ = request.reply.send(done.map_err(String::from));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if desktop.as_mut().is_some_and(|d| d.ibus.let_go().is_err()) {
                    desktop = None;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

/// The connections are kept from one text to the next; a failure with old ones, as after IBus
/// was restarted, is tried once more with new ones.
fn commit_on(desktop: &mut Option<Desktop>, request: &Request) -> Result<(), Failure> {
    if desktop.as_ref().is_some_and(Desktop::left) {
        *desktop = None;
    }
    if let Some(d) = desktop {
        match d.commit(request) {
            Err(Failure::Broken(_)) => *desktop = None,
            done => return done,
        }
    }
    let mut d = run(request.until, Desktop::open())??;
    let done = d.commit(request);
    if !matches!(done, Err(Failure::Broken(_))) {
        *desktop = Some(d);
    }
    done
}

/// The end of `what`, unless it is not there by `until`; then it is dropped where it stands.
fn run<T>(until: Instant, what: impl Future<Output = T>) -> Result<T, Failure> {
    let mut what = std::pin::pin!(what);
    let mut timer = false;
    zbus::block_on(std::future::poll_fn(|cx| {
        if let Poll::Ready(done) = what.as_mut().poll(cx) {
            return Poll::Ready(Ok(done));
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Poll::Ready(Err(Failure::Late));
        }
        if !std::mem::replace(&mut timer, true) {
            let waker = cx.waker().clone();
            std::thread::spawn(move || {
                std::thread::sleep(left);
                waker.wake();
            });
        }
        Poll::Pending
    }))
}

/// Why a text was not sent.
#[derive(Debug, PartialEq)]
enum Failure {
    /// The connection does not answer.
    Broken(String),
    /// The desktop has no place for it now.
    Refused(&'static str),
    /// The time for it is over.
    Late,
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
            Failure::Late => "the desktop did not answer in time".into(),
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
    async fn open() -> Result<Self, Failure> {
        let broken = |what: &str, e: zbus::Error| Failure::Broken(format!("{what}: {e}"));
        let session = connection::Builder::session()
            .build()
            .await
            .map_err(|e| broken("session bus", e))?;
        let shell = pid_of(&session, REMOTE_DESKTOP)
            .await
            .map_err(|e| broken("Mutter", e))?;
        let (file, address) = match std::env::var_os("IBUS_ADDRESS_FILE") {
            Some(file) => {
                let file = PathBuf::from(file);
                let (address, pid) =
                    address_in(&file).ok_or(Failure::Refused("no IBus runs in the desktop"))?;
                if !pids_on(&session).await.contains(&pid) {
                    return Err(Failure::Refused(
                        "the IBus that left its address is not this desktop's",
                    ));
                }
                (file, address)
            }
            None => {
                let dir = address_dir().ok_or(Failure::Refused("no home directory"))?;
                address_of(&dir, &pids_on(&session).await).map_err(Failure::Refused)?
            }
        };
        let ibus = IBus::connect(connection::Builder::address(address.as_str())).await?;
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

    fn commit(&mut self, request: &Request) -> Result<(), Failure> {
        if std::env::var_os("IBUS_ADDRESS_FILE").is_none()
            && another_shell(Path::new("/proc"), self.shell)
        {
            return Err(Failure::Refused(
                "another desktop of this account shares its IBus",
            ));
        }
        let desk = Desk {
            marks: &request.marks,
            tap: &|keys| {
                if let Some(host) = crate::running_compositor() {
                    host.tap_host_keys(keys);
                }
            },
            answer: &|until| {
                let call = self.session.call_method(
                    Some(REMOTE_DESKTOP),
                    REMOTE_DESKTOP_PATH,
                    Some("org.freedesktop.DBus.Properties"),
                    "Get",
                    &(REMOTE_DESKTOP, "SupportedDeviceTypes"),
                );
                Ok(run(until, call)?.map(drop)?)
            },
        };
        if let Some(why) = self.ibus.commit(&request.text, &desk, request.until)? {
            eprintln!("[HostCapture] Text handed to IBus may be lost: {why}.");
        }
        Ok(())
    }
}

/// What a text needs of the desktop beside IBus.
struct Desk<'a> {
    /// The keys (evdev) of [`MARKS`], or none.
    marks: &'a [u32],
    /// Presses and releases keys behind those typed before.
    tap: &'a dyn Fn(Vec<u32>),
    /// Has the Shell's main loop answer a question.
    answer: &'a dyn Fn(Instant) -> Result<(), Failure>,
}

impl Desk<'_> {
    /// Have the Shell go through what it took in before. Mutter hands a key from its input thread
    /// to the main loop that answers: the first answer may come ahead of it, the second cannot.
    fn answer(&self, until: Instant) -> Result<(), Failure> {
        (self.answer)(until)?;
        (self.answer)(until)
    }

    /// Wait for the keys without a mark: by what answers, then [`SETTLE`] for what does not.
    fn settle(&self, ibus: &IBus, until: Instant) -> Result<(), Failure> {
        self.answer(until)?;
        ibus.round_trip(until)?;
        std::thread::sleep(SETTLE);
        Ok(())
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
    ear: Arc<Ear>,
    /// The place in [`MARKS`] of the last mark used.
    mark: usize,
}

/// What the daemon has said, taken in and answered as it comes, on a thread of its own.
#[derive(Default)]
struct Ear {
    heard: Mutex<Heard>,
    news: Condvar,
}

#[derive(Default)]
struct Heard {
    /// The name is ours.
    held: bool,
    /// An input context has the focus.
    focused: bool,
    /// The focus, or the name, went since this was last cleared.
    left: bool,
    /// The mark that came through last.
    mark: Option<usize>,
    /// The engine left a mark unsaid, so none is sent until the focus moves.
    mute: bool,
    /// The call waited for, and whether it asks for the name.
    asked: Option<(std::num::NonZeroU32, bool)>,
    reply: Option<Message>,
    closed: bool,
}

impl Ear {
    async fn listen(&self, conn: Connection, mut stream: MessageStream) {
        while let Some(Ok(message)) =
            std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await
        {
            // A daemon that takes no answer is gone, which ends the stream.
            let _ = self.hear(&conn, &message).await;
            self.news.notify_all();
        }
        self.lock().closed = true;
        self.news.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, Heard> {
        self.heard.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn hear(&self, conn: &Connection, message: &Message) -> zbus::Result<()> {
        let header = message.header();
        let body = message.body();
        if matches!(message.message_type(), Type::MethodReturn | Type::Error) {
            let mut heard = self.lock();
            if let Some((_, name)) = heard
                .asked
                .take_if(|(call, _)| header.reply_serial() == Some(*call))
            {
                if name {
                    heard.held = body.deserialize().is_ok_and(|n: u32| OURS.contains(&n));
                }
                heard.reply = Some(message.clone());
            }
            return Ok(());
        }
        match header.member().map(|m| m.as_str()) {
            Some("FocusIn") => {
                let mut heard = self.lock();
                heard.focused = body
                    .deserialize::<zbus::ObjectPath<'_>>()
                    .is_ok_and(|path| !path.ends_with(NO_CONTEXT));
                heard.mute = false;
            }
            Some("FocusOut") => {
                let mut heard = self.lock();
                heard.focused = false;
                heard.left = true;
            }
            Some("NameLost") if body.deserialize::<&str>().is_ok_and(|n| n == PICKER) => {
                let mut heard = self.lock();
                heard.held = false;
                heard.focused = false;
                heard.left = true;
            }
            // A key no engine took, which the daemon holds back until this is answered.
            Some("ProcessKeyEvent") => conn.reply(&header, &false).await?,
            // Text of the engine's that came this way for the same reason.
            Some("CommitTextReceived") => {
                let text: Variant<'_> = body.deserialize()?;
                say(conn, "CommitText", &(text,)).await?;
            }
            Some("PanelExtensionReceived") => {
                let event: Variant<'_> = body.deserialize()?;
                let Some((name, enabled)) = shortcut(&event) else {
                    return Ok(());
                };
                let mark = name.strip_prefix(MARK).and_then(|n| n.parse().ok());
                if enabled {
                    // The engine is told too, unless it was a mark: it would drop its preedit.
                    say(conn, "PanelExtension", &(off(name, mark.is_none()),)).await?;
                }
                if mark.is_some() {
                    let mut heard = self.lock();
                    heard.mark = mark;
                    heard.mute = false;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// What `find` finds in what was heard, by `until`.
    fn wait<T>(
        &self,
        until: Instant,
        mut find: impl FnMut(&mut Heard) -> Option<T>,
    ) -> Result<T, Failure> {
        let mut heard = self.lock();
        loop {
            if let Some(found) = find(&mut heard) {
                return Ok(found);
            }
            if heard.closed {
                return Err(Failure::Broken("the connection was closed".into()));
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Failure::Late);
            }
            heard = self
                .news
                .wait_timeout(heard, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

impl IBus {
    async fn connect(to: connection::Builder<'_>) -> Result<Self, Failure> {
        let conn = to.build().await?;
        let mut stream = MessageStream::from(&conn);
        stream.set_max_queued(QUEUE);
        let ear = Arc::new(Ear::default());
        let (listener, its_conn) = (ear.clone(), conn.clone());
        std::thread::Builder::new()
            .name("pf-ibus-ear".into())
            .spawn(move || zbus::block_on(listener.listen(its_conn, stream)))
            .map_err(|e| Failure::Broken(e.to_string()))?;
        Ok(Self { conn, ear, mark: 0 })
    }

    fn heard(&self) -> MutexGuard<'_, Heard> {
        self.ear.lock()
    }

    /// The daemon's answer. Everything it said before has then been heard.
    fn ask<A>(&self, method: &str, args: &A, until: Instant) -> Result<Message, Failure>
    where
        A: serde::Serialize + zbus::zvariant::DynamicType,
    {
        let until = until.min(Instant::now() + ANSWER);
        let call = Message::method_call(DBUS_PATH, method)
            .destination(DBUS)
            .interface(DBUS)
            .build(args)?;
        {
            let mut heard = self.heard();
            heard.asked = Some((
                call.header().primary().serial_num(),
                method == "RequestName",
            ));
            heard.reply = None;
        }
        run(until, self.conn.send(&call))??;
        let reply = self.ear.wait(until, |heard| heard.reply.take())?;
        match reply.message_type() {
            Type::Error => Err(zbus::Error::from(reply).into()),
            _ => Ok(reply),
        }
    }

    /// Wait until the daemon has gone through what was sent before.
    fn round_trip(&self, until: Instant) -> Result<(), Failure> {
        self.ask("NameHasOwner", &(PICKER,), until).map(drop)
    }

    fn say<B>(&self, signal: &str, body: &B, until: Instant) -> Result<(), Failure>
    where
        B: serde::Serialize + zbus::zvariant::DynamicType,
    {
        Ok(run(until, say(&self.conn, signal, body))??)
    }

    /// Own the picker's name, and learn what has the focus, which the daemon says right after it
    /// gave the name.
    fn take(&self, until: Instant) -> Result<(), Failure> {
        let answer = self.ask("RequestName", &(PICKER, TAKE_NAME), until)?;
        if !self.heard().held {
            return Err(Failure::Refused(
                "another program is IBus's emoji picker and does not step aside",
            ));
        }
        if answer.body().deserialize::<u32>()? == OURS[0] {
            // Keys may still be going to the picker before us.
            self.say("PanelExtension", &(off("", false),), until)?;
            self.say("PanelExtensionRegisterKeys", &(mark_keys(),), until)?;
        }
        self.round_trip(until)
    }

    /// Wait until the keys typed before are through, by the last of `count` marks behind them.
    fn follow(&mut self, desk: &Desk<'_>, count: usize, until: Instant) -> Result<(), Failure> {
        let marks = desk.marks;
        if marks.len() != MARKS.len() || self.heard().mute {
            return desk.settle(self, until);
        }
        let next: Vec<usize> = (1..=count).map(|i| (self.mark + i) % MARKS.len()).collect();
        self.mark = next[count - 1];
        self.heard().mark = None;
        (desk.tap)(next.iter().map(|i| marks[*i]).collect());
        let came = |heard: &mut Heard| {
            let came = heard.mark == Some(self.mark);
            (came || !heard.focused).then_some(came)
        };
        match self.ear.wait(until.min(Instant::now() + FOLLOW), came) {
            Ok(true) => Ok(()),
            // Without a focus it goes to no engine.
            Ok(false) => desk.settle(self, until),
            Err(Failure::Late) => {
                self.heard().mute = true;
                desk.settle(self, until)
            }
            Err(e) => Err(e),
        }
    }

    /// Commit `text` behind the keys. On `Err` nothing of it was sent; else the answer is why some
    /// of it may not have arrived, if so.
    fn commit(
        &mut self,
        text: &str,
        desk: &Desk<'_>,
        mut until: Instant,
    ) -> Result<Option<String>, Failure> {
        self.take(until)?;
        if self.heard().focused {
            self.follow(desk, 1, until)?;
        } else {
            // One of the keys may be about to bring the focus. A mark would go to the program.
            desk.settle(self, until)?;
        }
        self.round_trip(until)?;
        for (i, piece) in pieces(text).enumerate() {
            // Once a piece is out the text counts as sent: typing it again would double it.
            let doubt = |why: String| Ok(Some(format!("{why}, from byte {} on", i * PIECE)));
            if i > 0 {
                // Mutter ends a commit towards the program when it is idle, and programs keep only
                // the last one until then. It also does ahead of a key it passes on, which the
                // release of the first mark is, and the second follows that.
                until = Instant::now() + LIMIT;
                if let Err(e) = self.follow(desk, 2, until) {
                    return doubt(e.into());
                }
            }
            {
                let mut heard = self.heard();
                heard.left = false;
                if !heard.held || !heard.focused {
                    let why = "nothing with the focus takes input-method text";
                    return match i {
                        0 => Err(Failure::Refused(why)),
                        _ => doubt(why.into()),
                    };
                }
            }
            match self.say("CommitText", &(ibus_text(piece),), until) {
                Err(Failure::Broken(e)) if i == 0 => return Err(Failure::Broken(e)),
                Err(e) => return doubt(e.into()),
                Ok(()) => {}
            }
            if let Err(e) = self.round_trip(until) {
                return doubt(e.into());
            }
            if self.heard().left {
                return doubt("the focus moved".into());
            }
        }
        // A click or a shortcut does not pass IBus, so the Shell has to have the text before it.
        let _ = desk.answer(until);
        Ok(None)
    }

    fn let_go(&mut self) -> Result<(), Failure> {
        let until = Instant::now() + ANSWER;
        self.say("PanelExtension", &(off("", false),), until)?;
        self.ask("ReleaseName", &(PICKER,), until)?;
        // The daemon may say that the name went after it has answered.
        self.round_trip(until)?;
        let mut heard = self.heard();
        heard.held = false;
        heard.focused = false;
        Ok(())
    }
}

impl Drop for IBus {
    /// The listener holds the connection too, and ends with it.
    fn drop(&mut self) {
        let _ = run(Instant::now() + ANSWER, self.conn.clone().close());
    }
}

/// A signal of the picker's to the daemon.
async fn say<B>(conn: &Connection, signal: &str, body: &B) -> zbus::Result<()>
where
    B: serde::Serialize + zbus::zvariant::DynamicType,
{
    conn.emit_signal(None::<&str>, PICKER_PATH, PANEL_IFACE, signal, body)
        .await
}

/// The name of the shortcut an `IBusExtensionEvent` is of, and whether it switches the picker on.
fn shortcut<'a>(event: &'a Variant<'_>) -> Option<(&'a str, bool)> {
    let Variant::Structure(event) = event else {
        return None;
    };
    match event.fields() {
        [_, _, _, Variant::Str(name), Variant::Bool(enabled), ..] => Some((name, *enabled)),
        _ => None,
    }
}

/// The `IBusExtensionEvent` that ends the picker's part in the input; with `engine`, the engine
/// hears it too, and takes the next press of its shortcut as the first.
fn off(name: &str, engine: bool) -> Variant<'_> {
    let none = std::collections::HashMap::<&str, Variant<'_>>::new();
    Variant::new(("IBusExtensionEvent", none, 1u32, name, false, engine, ""))
}

/// [`MARKS`] as the picker registers shortcuts: for each name the keysym, the keycode (0 for any),
/// and the modifiers of every way to press it. Caps Lock (2) and Num Lock (16) are not compared.
fn mark_keys() -> Variant<'static> {
    let keys = |keysym: u32| -> Vec<Variant<'static>> {
        (0..=0xFF)
            .filter(|modifiers| modifiers & 0x12 == 0)
            .map(|modifiers: i32| Variant::new((keysym as i32, 0i32, modifiers)))
            .collect()
    };
    let shortcuts: std::collections::HashMap<String, Variant<'static>> = MARKS
        .iter()
        .enumerate()
        .map(|(i, keysym)| (format!("{MARK}{i}"), Variant::new(keys(*keysym))))
        .collect();
    Variant::new(shortcuts)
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
