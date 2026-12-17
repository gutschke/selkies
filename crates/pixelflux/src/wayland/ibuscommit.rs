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
//! So it does amid a dead-key or compose sequence, where IBus's own engine drops the mark, and
//! goes on with the sequence behind the text.
//!
//! Nothing tells when the program has handled a key, and a GTK one can still put text before it, so
//! text right behind a key is held back for [`DRAW`]. A window that is busy for longer swaps them.
//!
//! A shortcut makes the daemon pass every key no engine took to the picker, and wait for its
//! answer, until the picker ends that, so [`Ear`] does both whenever it is told, for the user's
//! own shortcuts too, which have no effect while the name is ours. IBus's picker does not end one
//! it does not know, and every window would be deaf, whichever has the focus, until Escape or our
//! next text. A mark may come long after the text was given up, so the connection is kept then, and
//! the marks are taken back before the name is.
//!
//! Keys, buttons, and scrolling wait behind a text, so it has [`LIMIT`] for everything, and what
//! was not sent by then never is: the caller has typed in its place what it can. The desktop is
//! then asked whether it answers again, and until it does, texts are refused.

use std::collections::HashSet;
use std::io::Read;
use std::num::{NonZeroU32, NonZeroUsize};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, mpsc};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use crate::wayland::eiclient::character;
use zbus::export::futures_core::Stream;
use zbus::message::Type;
use zbus::{Connection, Message, MessageStream, Variant, connection};

pub(super) const DBUS: &str = "org.freedesktop.DBus";
pub(super) const DBUS_PATH: &str = "/org/freedesktop/DBus";
const PICKER: &str = "org.freedesktop.IBus.Panel.Extension.Emoji";
const PICKER_PATH: &str = "/org/freedesktop/IBus/Panel/Extension/Emoji";
pub(super) const PANEL_IFACE: &str = "org.freedesktop.IBus.Panel";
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
/// What is waited for an answer by a text behind one that had none, and with no text to send.
const ANSWER: Duration = Duration::from_millis(500);
/// What a mark may take; a Shell busy for longer is not told from an engine that tells nothing.
const FOLLOW: Duration = Duration::from_secs(1);
/// What an engine that does not tell may take for the last key before the text.
const SETTLE: Duration = Duration::from_millis(10);
/// How long after a key a text is sent, for a window to draw what the key before typed. GTK, 3 and
/// 4, queues a key it reads but inserts a text at once (GTK issue 8431), so a text read together
/// with the keys before it comes out ahead of them, and GTK 4 reads nothing while it draws. No
/// program tells when it is through, so this is a guess: a window busy for longer still swaps them.
const DRAW: Duration = Duration::from_millis(30);
/// How long a desktop that did not answer is listened to before it is asked again.
const REST: Duration = Duration::from_secs(3);
/// How long the name is kept after a text, for the next.
const HOLD: Duration = Duration::from_secs(2);
/// How long the name is kept for a mark that did not come, which the engine may still have.
const OWED: Duration = Duration::from_secs(10);
/// How long no mark is sent after the engine left one unsaid: it may have been amid a dead-key
/// sequence the first time, and tells nothing at all if the next is not said either.
const MUTE: [Duration; 2] = [HOLD, Duration::from_secs(60)];
/// What an address file may hold, which is far more than IBus writes.
const ADDRESS: u64 = 64 << 10;
/// Bytes per commit, as many as text-input allows in one.
const PIECE: usize = 4000;
/// The messages kept until [`Ear`] is run again.
const QUEUE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

struct Request {
    text: String,
    marks: Vec<u32>,
    pause: Duration,
    until: Instant,
    reply: mpsc::SyncSender<Result<(), String>>,
}

/// What is left of [`DRAW`] for a text that comes `quiet` after the last key.
pub(crate) fn pause(quiet: Option<Duration>) -> Duration {
    quiet.map_or(Duration::ZERO, |quiet| DRAW.saturating_sub(quiet))
}

/// Commit `text` to whatever has the focus, behind the keys the host took in before and `pause`;
/// `marks` are the keys (evdev) its layout has for [`MARKS`], if it has them. On `Err` nothing of
/// it was sent, nor will be. Blocking, about until `until`, to which the pause is added.
pub(crate) fn commit(
    text: &str,
    marks: Vec<u32>,
    pause: Duration,
    until: Instant,
) -> Result<(), String> {
    static WORKER: LazyLock<Mutex<mpsc::Sender<Request>>> = LazyLock::new(|| {
        let (tx, rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("pf-ibus".into())
            .spawn(move || serve(&rx, None))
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
            pause,
            until,
            reply,
        })
        .map_err(|_| "the IBus thread ended")?;
    answer.recv().map_err(|_| "the IBus thread ended")?
}

fn serve(requests: &mpsc::Receiver<Request>, mut desktop: Option<Desktop>) {
    // A desktop that did not answer: where it comes from once it does, and until when a text waits.
    let mut asked: Option<(mpsc::Receiver<Option<Desktop>>, Instant)> = None;
    loop {
        let request = if asked.is_some() || desktop.as_ref().is_some_and(|d| d.ibus.heard().held) {
            requests.recv_timeout(HOLD)
        } else {
            requests
                .recv()
                .map_err(|_| mpsc::RecvTimeoutError::Disconnected)
        };
        if matches!(request, Err(mpsc::RecvTimeoutError::Disconnected)) {
            return;
        }
        if let Some((answered, until)) = &asked {
            let left = match request {
                Ok(_) => until.saturating_duration_since(Instant::now()),
                Err(_) => Duration::ZERO,
            };
            match answered.recv_timeout(left) {
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Ok(request) = request {
                        let _ = request
                            .reply
                            .send(Err("the desktop does not answer".into()));
                    }
                    continue;
                }
                answer => desktop = answer.ok().flatten(),
            }
            asked = None;
        }
        let done = match &request {
            Ok(request) => commit_on(&mut desktop, request),
            // Also when it answers again, for it may have given the name since.
            Err(_) => desktop.as_mut().map_or(Ok(()), |d| d.ibus.let_go()),
        };
        let late = desktop
            .as_mut()
            .is_some_and(|d| std::mem::take(&mut d.ibus.late));
        if late || done == Err(Failure::Late) {
            // It may still own the name, with a mark on its way, so it is kept.
            asked = Some((ask_again(desktop.take()), Instant::now() + ANSWER));
        } else if matches!(done, Err(Failure::Broken(_))) {
            desktop = None;
        }
        if let Ok(request) = request {
            let _ = request.reply.send(done.map_err(String::from));
        }
    }
}

/// The desktop once it answers, or a new one if there is none, on a thread of its own; `None` if
/// it is gone.
fn ask_again(desktop: Option<Desktop>) -> mpsc::Receiver<Option<Desktop>> {
    let (tx, rx) = mpsc::channel();
    let ask = move || {
        let desktop = loop {
            let until = Instant::now() + REST;
            match &desktop {
                Some(d) => match d.answers(until) {
                    Ok(()) => break desktop,
                    Err(Failure::Late) if !d.left() => {}
                    Err(_) => break None,
                },
                None => {
                    if let Ok(opened) = run(until, Desktop::open()) {
                        break opened.ok();
                    }
                }
            }
        };
        let _ = tx.send(desktop);
    };
    // Without a thread `tx` is dropped, and the next text finds out itself.
    let _ = std::thread::Builder::new()
        .name("pf-ibus-ask".into())
        .spawn(ask);
    rx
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
pub(super) fn run<T>(until: Instant, what: impl Future<Output = T>) -> Result<T, Failure> {
    let mut what = std::pin::pin!(what);
    let mut timer = None;
    zbus::block_on(std::future::poll_fn(|cx| {
        if let Poll::Ready(done) = what.as_mut().poll(cx) {
            return Poll::Ready(Ok(done));
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Poll::Ready(Err(Failure::Late));
        }
        timer.get_or_insert_with(|| alarm(left, cx.waker().clone()));
        Poll::Pending
    }))
}

/// Wakes `waker` after `left`, unless what this returns is dropped before.
fn alarm(left: Duration, waker: Waker) -> mpsc::Sender<()> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        if rx.recv_timeout(left) == Err(mpsc::RecvTimeoutError::Timeout) {
            waker.wake();
        }
    });
    tx
}

/// Why a text was not sent.
#[derive(Debug, PartialEq)]
pub(super) enum Failure {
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
        let (file, address) = find(&session).await.map_err(Failure::Refused)?;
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

    /// Whether the daemon and the Shell answer.
    fn answers(&self, until: Instant) -> Result<(), Failure> {
        self.ibus.round_trip(until)?;
        ask_shell(&self.session, until)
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
            pause: request.pause,
            tap: &|keys| {
                if let Some(host) = crate::running_compositor() {
                    host.tap_host_keys(keys);
                }
            },
            answer: &|until| ask_shell(&self.session, until),
        };
        if let Some(why) = self.ibus.commit(&request.text, &desk, request.until)? {
            eprintln!("[HostCapture] Text handed to IBus may be lost: {why}.");
        }
        Ok(())
    }
}

/// Have the main loop of the Shell on `session` answer a question.
fn ask_shell(session: &Connection, until: Instant) -> Result<(), Failure> {
    let call = session.call_method(
        Some(REMOTE_DESKTOP),
        REMOTE_DESKTOP_PATH,
        Some("org.freedesktop.DBus.Properties"),
        "Get",
        &(REMOTE_DESKTOP, "SupportedDeviceTypes"),
    );
    Ok(run(until, call)?.map(drop)?)
}

/// What a text needs of the desktop beside IBus.
struct Desk<'a> {
    /// The keys (evdev) of [`MARKS`], or none.
    marks: &'a [u32],
    /// How long the text is held back once the Shell has passed the keys on.
    pause: Duration,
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

/// Where the daemon of the desktop on `session` left its address, and the address.
pub(super) async fn find(session: &Connection) -> Result<(PathBuf, String), &'static str> {
    let Some(file) = std::env::var_os("IBUS_ADDRESS_FILE") else {
        let dir = address_dir().ok_or("no home directory")?;
        return address_of(&dir, &pids_on(session).await);
    };
    let file = PathBuf::from(file);
    let (address, pid) = address_in(&file).ok_or("no IBus runs in the desktop")?;
    if !pids_on(session).await.contains(&pid) {
        return Err("the IBus that left its address is not this desktop's");
    }
    Ok((file, address))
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
pub(super) fn address_in(file: &Path) -> Option<(String, u32)> {
    // Opening a FIFO, and reading it, would wait for who writes to it.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(file)
        .ok()
        .filter(|f| f.metadata().is_ok_and(|m| m.is_file()))?;
    let mut text = String::new();
    file.take(ADDRESS).read_to_string(&mut text).ok()?;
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
    /// The daemon was told of the marks since it gave the name.
    registered: bool,
    /// When the engine was made to forget them.
    freed: Option<Instant>,
    /// There was no answer in time behind the last text, which was sent.
    late: bool,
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
    /// The mark sent last, until it comes through.
    due: Option<usize>,
    /// How many marks in a row the engine left unsaid, and until when none is sent for it.
    unsaid: usize,
    mute: Option<Instant>,
    /// The call waited for, and whether it asks for the name.
    asked: Option<(NonZeroU32, bool)>,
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
                    heard.due.take_if(|due| Some(*due) == mark);
                    heard.unsaid = 0;
                    heard.mute = None;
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
        Ok(Self {
            conn,
            ear,
            mark: 0,
            registered: false,
            freed: None,
            late: false,
        })
    }

    fn heard(&self) -> MutexGuard<'_, Heard> {
        self.ear.lock()
    }

    /// Put something on the way to the daemon. One that does not even read leaves no more to do
    /// with the connection, on which part of a message may be.
    fn send(&self, what: impl Future<Output = zbus::Result<()>>) -> Result<(), Failure> {
        match run(Instant::now() + ANSWER, what) {
            Err(Failure::Late) => Err(Failure::Broken("the daemon does not read".into())),
            sent => Ok(sent??),
        }
    }

    /// The daemon's answer. Everything it said before has then been heard.
    fn ask<A>(&self, method: &str, args: &A, until: Instant) -> Result<Message, Failure>
    where
        A: serde::Serialize + zbus::zvariant::DynamicType,
    {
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
        self.send(self.conn.send(&call))?;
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

    fn say<B>(&self, signal: &str, body: &B) -> Result<(), Failure>
    where
        B: serde::Serialize + zbus::zvariant::DynamicType,
    {
        self.send(say(&self.conn, signal, body))
    }

    /// Own the picker's name, and learn what has the focus, which the daemon says right after it
    /// gave the name.
    fn take(&mut self, until: Instant) -> Result<(), Failure> {
        let answer = self.ask("RequestName", &(PICKER, TAKE_NAME), until)?;
        if !self.heard().held {
            return Err(Failure::Refused(
                "another program is IBus's emoji picker and does not step aside",
            ));
        }
        if answer.body().deserialize::<u32>()? == OURS[0] || !self.registered {
            // Keys may still be going to the picker before us.
            self.say("PanelExtension", &(off("", false),))?;
            self.say("PanelExtensionRegisterKeys", &(mark_keys(true),))?;
            self.registered = true;
            self.freed = None;
        }
        self.round_trip(until)
    }

    /// Wait until the keys typed before are through, by the last of `count` marks behind them.
    fn follow(&mut self, desk: &Desk<'_>, count: usize, until: Instant) -> Result<(), Failure> {
        let marks = desk.marks;
        let mute = self.heard().mute.is_some_and(|mute| Instant::now() < mute);
        if marks.len() != MARKS.len() || mute {
            return desk.settle(self, until);
        }
        let next: Vec<usize> = (1..=count).map(|i| (self.mark + i) % MARKS.len()).collect();
        self.mark = next[count - 1];
        self.heard().due = Some(self.mark);
        (desk.tap)(next.iter().map(|i| marks[*i]).collect());
        let came = |heard: &mut Heard| {
            let came = heard.due.is_none();
            (came || !heard.focused).then_some(came)
        };
        match self.ear.wait(until.min(Instant::now() + FOLLOW), came) {
            Ok(true) => Ok(()),
            // Without a focus it goes to no engine.
            Ok(false) => desk.settle(self, until),
            Err(Failure::Late) => {
                {
                    let mut heard = self.heard();
                    heard.mute = Some(Instant::now() + MUTE[heard.unsaid.min(1)]);
                    heard.unsaid += 1;
                }
                eprintln!(
                    "[HostCapture] The input method does not tell when the keys before a text are \
                     through; the text may overtake them."
                );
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
        self.late = false;
        self.take(until)?;
        if self.heard().focused {
            self.follow(desk, 1, until)?;
        } else {
            // One of the keys may be about to bring the focus. A mark would go to the program.
            desk.settle(self, until)?;
        }
        if !desk.pause.is_zero() {
            // For the pause to begin with the key at the window. The text goes without an answer
            // too, while there is time for it.
            let _ = desk.answer(until - ANSWER);
            std::thread::sleep(desk.pause);
            until += desk.pause;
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
                    self.late = e == Failure::Late;
                    return doubt(e.into());
                }
            }
            {
                let mut heard = self.heard();
                if i == 0 {
                    heard.left = false;
                } else if heard.left {
                    return doubt("the focus moved".into());
                }
                if !heard.held || !heard.focused {
                    let why = "nothing with the focus takes input-method text";
                    return match i {
                        0 => Err(Failure::Refused(why)),
                        _ => doubt(why.into()),
                    };
                }
            }
            match self.say("CommitText", &(ibus_text(piece),)) {
                Err(Failure::Broken(e)) if i == 0 => return Err(Failure::Broken(e)),
                Err(e) => return doubt(e.into()),
                Ok(()) => {}
            }
            if let Err(e) = self.round_trip(until) {
                self.late = e == Failure::Late;
                return doubt(e.into());
            }
            if self.heard().left {
                return doubt("the focus moved".into());
            }
        }
        // A click or a shortcut does not pass IBus, so the Shell has to have the text before it.
        let there = desk.answer(until).and_then(|()| self.round_trip(until));
        self.late = there == Err(Failure::Late);
        let left = self.heard().left;
        Ok(left.then(|| "the focus moved right behind it".into()))
    }

    /// Give the name back, unless a mark is owed that the engine may have: then it is for the
    /// caller to try again.
    fn let_go(&mut self) -> Result<(), Failure> {
        let until = Instant::now() + ANSWER;
        self.registered = false;
        // A mark that comes after the name went would leave the windows deaf. One the Shell still
        // has goes to the program as a key from here on.
        let freed = match self.freed {
            Some(freed) => freed,
            None => {
                self.say("PanelExtensionRegisterKeys", &(mark_keys(false),))?;
                self.round_trip(until)?;
                *self.freed.insert(Instant::now())
            }
        };
        if self.heard().due.is_some() && freed.elapsed() < OWED {
            return Ok(());
        }
        self.say("PanelExtension", &(off("", false),))?;
        self.ask("ReleaseName", &(PICKER,), until)?;
        // The daemon may say that the name went after it has answered.
        self.round_trip(until)?;
        let mut heard = self.heard();
        heard.held = false;
        heard.focused = false;
        heard.due = None;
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
/// Unless `on`, there is no way, for which the engine forgets the name.
fn mark_keys(on: bool) -> Variant<'static> {
    let keys = |keysym: u32| -> Vec<Variant<'static>> {
        (0..=0xFF)
            .filter(|modifiers| on && modifiers & 0x12 == 0)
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
