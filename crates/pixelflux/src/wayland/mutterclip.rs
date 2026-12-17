//! The clipboard of a directly driven Mutter (`PIXELFLUX_MUTTER_DIRECT`), carried by the one
//! RemoteDesktop session that already drives its input: Mutter offers clients no data-control
//! protocol, so `dcclient` finds nothing there.
//!
//! The process holds one [`Hub`], which outlives the sessions: what this side offers, what the
//! desktop holds, the watch, and a write still waiting for a session. Each session gets a worker
//! thread ([`carry`]) that makes every protocol call in order and keeps draining the session's
//! signals while it waits for a reply, since a connection whose signal queue is full reads no
//! further, the reply and the input calls beside it included. Callers wait for the worker with a
//! bound; the bytes of a transfer never pass it. A read is drained by its caller and each paste
//! is served by a thread of its own, so a program that hangs on its end of a pipe holds up
//! nothing else.
//!
//! The clipboard is off until [`allow`] is called: a session is told `EnableClipboard` only then.
//! It is never told `DisableClipboard`, after which Mutter 50 refuses to enable it again.
//!
//! Mutter keeps a copy of every selection and takes the clipboard with it when the owner goes.
//! Three things follow. It asks for that copy the moment a selection is set, before anybody can
//! paste, so that first fetch is not counted as served. Dropping a selection would bring its copy
//! back, so a clear first offers a type Mutter keeps no copy of. And its copy coming back is not a
//! copy anyone made, and holds one type of the many the original had, so the watch hears of it only
//! where the original went before it was read.
//!
//! Mutter's copy of a secret carries no mark of one, so it reads as an empty clipboard. A session
//! that opens on what looks like such a copy of a text cannot know what it is of, and takes it for
//! a secret's too.
//!
//! This side's own selections are not reported to the watch at all, and are read back from here:
//! Mutter refuses to read a session its own.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::os::fd::OwnedFd;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use zbus::export::futures_core::Stream;
use zbus::proxy::SignalStream;
use zbus::{Message, OwnedVariant, Proxy, Variant};

use crate::sink::SelectionWatch;
use crate::wayland::portal::PortalSession;
use crate::wayland::wlclient::{IO_TIMEOUT, READ_CAP_MAX, read_fd_within, write_fd_all};

/// One flavor of a selection: its mime and its bytes.
type Entry = (String, Vec<u8>);

/// How long one read of the desktop's selection may take. Mutter cuts a transfer off after 15 s
/// by closing the pipe, which reads as the end of the data, so the read has to fail first.
const READ_TOTAL: Duration = Duration::from_secs(10);
/// How long comparing Mutter's kept copy with this side's selection may take, on the worker.
const COMPARE_IDLE: Duration = Duration::from_secs(1);
const COMPARE_TOTAL: Duration = Duration::from_secs(2);
/// Pastes served at once, each on a thread; one more is answered with nothing.
const PASTES_MAX: usize = 8;
/// Signals held while a call waits for its reply; later ones are dropped, and Mutter gives up on
/// a transfer nobody answers by itself.
const SIGNALS_MAX: usize = 256;
/// Types taken from one selection.
const MIMES_MAX: usize = 256;
/// Fetches remembered per selection, so a program asking in a loop does not grow the list.
const SERVED_MAX: usize = 1024;
/// How soon after an owner went Mutter's own copy takes its place, in the same pass of its main
/// loop; a selection that comes later is a person's.
const TAKEOVER: Duration = Duration::from_secs(1);
/// The type a clear offers before it drops the selection: one Mutter keeps no copy of.
const BLANK: &str = "application/x-pixelflux-empty";
/// The types Mutter keeps a copy of, the one it prefers last (`meta-clipboard-manager.c`).
const KEPT_MIMES: [&str; 9] = [
    "image/tiff",
    "image/bmp",
    "image/gif",
    "image/jpeg",
    "image/webp",
    "image/png",
    "image/svg+xml",
    "text/plain",
    "text/plain;charset=utf-8",
];
/// How much of a text Mutter's copy holds.
const KEPT_TEXT: usize = 4 * 1024 * 1024;
/// What every spelling of the type that marks a password manager's secret ends in.
const SECRET_HINT: &str = "x-kde-passwordManagerHint";

/// The type Mutter keeps its copy of a selection offering `mimes` under, if it keeps one.
fn kept_mime(mimes: &[String]) -> Option<&str> {
    KEPT_MIMES
        .iter()
        .rev()
        .copied()
        .find(|kept| mimes.iter().any(|m| m == kept))
}

/// What this side offers, and the number of the write that offered it.
#[derive(Clone)]
struct Offer {
    no: u64,
    entries: Arc<[Entry]>,
}

impl Offer {
    fn mimes(&self) -> Vec<String> {
        self.entries.iter().map(|(m, _)| m.clone()).collect()
    }

    fn get(&self, mime: &str) -> Option<&[u8]> {
        self.entries
            .iter()
            .find(|(m, _)| m == mime)
            .map(|(_, d)| d.as_slice())
    }
}

/// What Mutter has yet to be told: the selection of [`State::ours`], or that there is none.
#[derive(Clone, Copy)]
enum Todo {
    Offer,
    Clear,
}

/// A read of the desktop's selection waiting for the worker, and where its pipe goes.
type ReadRequest = (String, mpsc::SyncSender<Result<OwnedFd, String>>);

#[derive(Default)]
struct State {
    allowed: bool,
    /// The session that carries the clipboard, while one is open.
    link: Option<Arc<Link>>,
    /// Why the session open now carries no clipboard, where Mutter refused it.
    refused: Option<String>,
    watch: Option<Arc<dyn SelectionWatch>>,
    /// This side's selection, until another takes its place.
    ours: Option<Offer>,
    /// The types the desktop's own selection offers.
    held: Vec<String>,
    /// Counts the copies the watch was told of; `taken` is the last one read to its end.
    copies: u64,
    taken: u64,
    /// Numbers the writes and clears; `settled` is the last one Mutter answered.
    no: u64,
    settled: u64,
    todo: Option<(u64, Todo)>,
    /// The last change the worker took up: it is made, however late Mutter answers.
    begun: u64,
    /// A change was withdrawn, so what the desktop did meanwhile has yet to be taken in.
    recheck: bool,
    failed: Option<(u64, String)>,
    read: Option<ReadRequest>,
    /// The types the last write's selection has served to pasters, in order.
    served: Vec<String>,
}

impl State {
    fn carried_by(&self, link: &Arc<Link>) -> bool {
        self.link.as_ref().is_some_and(|l| Arc::ptr_eq(l, link))
    }
}

/// The clipboard's state across sessions.
#[derive(Default)]
struct Hub {
    state: Mutex<State>,
    changed: Condvar,
    /// Mutter serves a session one read at a time.
    reading: Mutex<()>,
}

/// A session's worker as the hub wakes and stops it.
#[derive(Default)]
struct Link {
    stopped: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Link {
    fn wake(&self) {
        let waker = self.waker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(w) = waker {
            w.wake();
        }
    }

    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// A session's hold on the clipboard; dropping it ends the worker, and leaves this side's
/// selection to the next session.
pub(crate) struct ClipboardLink {
    hub: Arc<Hub>,
    link: Arc<Link>,
}

impl Drop for ClipboardLink {
    fn drop(&mut self) {
        self.link.stopped.store(true, Ordering::Release);
        self.hub.detach(&self.link);
        self.link.wake();
    }
}

static HUB: LazyLock<Arc<Hub>> = LazyLock::new(Arc::default);

/// Let sessions carry the clipboard, the one open now included.
pub(crate) fn allow() {
    HUB.allow();
}

/// The types the clipboard offers, none for nothing copied or no session.
pub(crate) fn types() -> Result<Vec<String>, String> {
    HUB.types()
}

/// The clipboard's content as `mime`, or None where it does not offer that type.
pub(crate) fn read(mime: &str) -> Result<Option<Vec<u8>>, String> {
    HUB.read(mime)
}

/// Take the selection with `entries`, or hold them for the next session where none is open. Mutter
/// has the selection when this returns, so a paste may follow at once.
pub(crate) fn write(entries: Vec<Entry>) -> Result<(), String> {
    HUB.write(entries)
}

/// Empty the clipboard, whoever holds it.
pub(crate) fn clear() -> Result<(), String> {
    HUB.clear()
}

/// The types the last write's selection has served to pasters, once it has served more than
/// `after` of them or `timeout` has passed.
pub(crate) fn served(after: usize, timeout: Duration) -> Vec<String> {
    HUB.served(after, timeout)
}

/// Report every copy made in the desktop to `watch`, in place of the watch before it.
pub(crate) fn watch(watch: Arc<dyn SelectionWatch>) {
    HUB.watch(watch);
}

/// Stop the watch.
pub(crate) fn unwatch() {
    HUB.lock().watch = None;
}

/// Have `session` carry the clipboard, where it is Mutter's own remote-desktop session. The
/// worker does all that waits on Mutter, so this returns at once.
pub(crate) fn attach(session: &PortalSession) -> Option<ClipboardLink> {
    let remote = session.mutter_remote()?;
    let (hub, link) = (HUB.clone(), Arc::new(Link::default()));
    hub.attach(&link);
    let held = ClipboardLink {
        hub: hub.clone(),
        link: link.clone(),
    };
    std::thread::Builder::new()
        .name("pf-mutter-clip".into())
        .spawn(move || match MutterBus::new(remote) {
            Ok(bus) => carry(&hub, &link, bus),
            Err(e) => hub.refuse(&link, e),
        })
        .ok()?;
    Some(held)
}

impl Hub {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn allow(&self) {
        self.lock().allowed = true;
        self.changed.notify_all();
    }

    fn types(&self) -> Result<Vec<String>, String> {
        let s = self.lock();
        if let Some(e) = &s.refused {
            return Err(e.clone());
        }
        Ok(s.ours.as_ref().map_or_else(|| s.held.clone(), Offer::mimes))
    }

    fn read(&self, mime: &str) -> Result<Option<Vec<u8>>, String> {
        let _one = self.reading.lock().unwrap_or_else(|e| e.into_inner());
        let (tx, rx) = mpsc::sync_channel(1);
        let copy = {
            let mut s = self.lock();
            if let Some(ours) = &s.ours {
                return Ok(ours.get(mime).map(<[u8]>::to_vec));
            }
            if s.link.is_none() || !s.held.iter().any(|m| m == mime) {
                return Ok(None);
            }
            s.read = Some((mime.to_string(), tx));
            if let Some(link) = &s.link {
                link.wake();
            }
            s.copies
        };
        let fd = rx
            .recv_timeout(IO_TIMEOUT)
            .map_err(|_| "Mutter did not answer the clipboard read")??;
        let data = read_fd_within(&fd, IO_TIMEOUT, READ_TOTAL, READ_CAP_MAX)?;
        if !data.is_empty() {
            self.lock().taken = copy;
        }
        Ok(Some(data))
    }

    fn write(&self, entries: Vec<Entry>) -> Result<(), String> {
        if entries.is_empty() {
            return self.clear();
        }
        let mut s = self.lock();
        if !s.allowed {
            return Err("the session's clipboard is off".into());
        }
        s.no += 1;
        let before = s.ours.take();
        s.ours = Some(Offer {
            no: s.no,
            entries: entries.into(),
        });
        s.served.clear();
        self.settle(s, Todo::Offer, before)
    }

    fn clear(&self) -> Result<(), String> {
        let mut s = self.lock();
        if !s.allowed {
            return Ok(());
        }
        s.no += 1;
        let before = s.ours.take();
        self.settle(s, Todo::Clear, before)
    }

    /// Hand the worker the change numbered last and wait for Mutter to have it. With no session,
    /// or with one that ends meanwhile, the change stays for the next. One the worker did not get to
    /// in time is withdrawn, which leaves the clipboard as it was, `before` included: its caller is
    /// told it failed, so it must not happen later.
    fn settle(
        &self,
        mut s: MutexGuard<'_, State>,
        todo: Todo,
        before: Option<Offer>,
    ) -> Result<(), String> {
        if let Some(e) = &s.refused {
            return Err(e.clone());
        }
        let no = s.no;
        s.held.clear();
        s.todo = Some((no, todo));
        if let Some(link) = &s.link {
            link.wake();
        }
        let (mut s, _) = self
            .changed
            .wait_timeout_while(s, IO_TIMEOUT, |s| s.settled < no && s.link.is_some())
            .unwrap_or_else(|e| e.into_inner());
        if s.settled < no && s.begun < no && s.no == no && s.link.is_some() {
            s.todo = None;
            s.ours = before;
            s.recheck = true;
            if let Some(link) = &s.link {
                link.wake();
            }
        }
        match (&s.refused, &s.failed) {
            (Some(e), _) => Err(e.clone()),
            (None, Some((failed, e))) if *failed == no => Err(e.clone()),
            _ if s.settled < no && s.link.is_some() => {
                Err("Mutter did not answer the clipboard change".into())
            }
            _ => Ok(()),
        }
    }

    fn served(&self, after: usize, timeout: Duration) -> Vec<String> {
        let (s, _) = self
            .changed
            .wait_timeout_while(self.lock(), timeout, |s| s.served.len() <= after)
            .unwrap_or_else(|e| e.into_inner());
        s.served.clone()
    }

    /// A paste of the write numbered `no` has been served as `mime`.
    fn count_served(&self, no: u64, mime: String) {
        let mut s = self.lock();
        if s.ours.as_ref().is_some_and(|o| o.no == no) && s.served.len() < SERVED_MAX {
            s.served.push(mime);
            self.changed.notify_all();
        }
    }

    /// A copy made before the watch was is nobody's news, so it is only told to look.
    fn watch(&self, watch: Arc<dyn SelectionWatch>) {
        let look = {
            let mut s = self.lock();
            s.watch = Some(watch.clone());
            !s.held.is_empty()
        };
        if look {
            watch.mimes(Vec::new());
        }
    }

    fn attach(&self, link: &Arc<Link>) {
        let mut s = self.lock();
        s.link = Some(link.clone());
        s.refused = None;
        s.held.clear();
        s.read = None;
    }

    fn detach(&self, link: &Arc<Link>) {
        let mut s = self.lock();
        if s.carried_by(link) {
            s.link = None;
            s.held.clear();
            s.read = None;
        }
        self.changed.notify_all();
    }

    /// Mutter gave this session no clipboard: calls fail with `why` until another session opens.
    fn refuse(&self, link: &Arc<Link>, why: String) {
        let mut s = self.lock();
        if s.carried_by(link) && !link.stopped() {
            eprintln!("[Clipboard] Mutter's session carries no clipboard: {why}");
            s.refused = Some(why);
            s.link = None;
        }
        self.changed.notify_all();
    }

    /// Wait until the clipboard may be carried; false once the session ended first.
    fn wait_allowed(&self, link: &Link) -> bool {
        let s = self
            .changed
            .wait_while(self.lock(), |s| !s.allowed && !link.stopped())
            .unwrap_or_else(|e| e.into_inner());
        s.allowed && !link.stopped()
    }

    fn has_work(&self, link: &Arc<Link>) -> bool {
        let s = self.lock();
        s.carried_by(link) && (s.todo.is_some() || s.read.is_some() || s.recheck)
    }

    fn todo(&self, link: &Arc<Link>) -> Option<(u64, Todo, Option<Offer>)> {
        let mut s = self.lock();
        let (no, todo) = s.todo.filter(|_| s.carried_by(link))?;
        s.begun = no;
        Some((no, todo, s.ours.clone()))
    }

    /// Mutter answered change `no`. One a newer change overtook only lets its own caller go.
    fn settled(&self, link: &Arc<Link>, no: u64, outcome: Result<(), String>) {
        let mut s = self.lock();
        if !s.carried_by(link) {
            return;
        }
        s.settled = no;
        s.todo = s.todo.filter(|(n, _)| *n != no);
        if let Err(e) = outcome {
            if s.ours.as_ref().is_some_and(|o| o.no == no) {
                s.ours = None;
            }
            s.failed = Some((no, e));
        }
        self.changed.notify_all();
    }

    /// The desktop's selection is now one of its own, offering `mimes`; the watch hears of it as
    /// a copy, is told to look, or is told nothing. Nothing where this side has a newer change
    /// under way.
    fn desktop_holds(&self, link: &Arc<Link>, mimes: Vec<String>, report: Report) -> bool {
        let (watch, told) = {
            let mut s = self.lock();
            if !s.carried_by(link) || s.todo.is_some() {
                return false;
            }
            s.ours = None;
            if report != Report::Quiet {
                s.copies += 1;
            }
            let told = match report {
                Report::Copy => Some(mimes.clone()),
                Report::Look => Some(Vec::new()),
                Report::Quiet => None,
            };
            s.held = mimes;
            (s.watch.clone(), told)
        };
        if let Some(watch) = watch
            && let Some(told) = told
            && !crate::SHUTDOWN.load(Ordering::Relaxed)
        {
            watch.mimes(told);
        }
        true
    }
}

/// What the watch is to be told of a change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Report {
    /// Somebody copied.
    Copy,
    /// The clipboard may hold something else, though nobody copied.
    Look,
    /// Nothing: what the watch was told of is as good as it gets.
    Quiet,
}

/// An owner that just went.
struct Went {
    mimes: Vec<String>,
    at: Instant,
    /// Its copy was told to the watch, and read.
    taken: bool,
}

/// Whether a selection offering `mimes` is marked a secret.
fn is_secret(mimes: &[String]) -> bool {
    mimes.iter().any(|m| m.ends_with(SECRET_HINT))
}

/// The clipboard's owner as Mutter's `SelectionOwnerChanged` signals tell it, folded one by one
/// so that a burst of them is reported once, as what it came to.
#[derive(Default)]
struct Owner {
    /// This session owns the selection.
    own: bool,
    mimes: Vec<String>,
    went: Option<Went>,
    report: Option<Report>,
}

impl Owner {
    /// Fold in one change. After an owner goes, Mutter's own copy takes over under the one type
    /// it was kept as, poorer than what the watch was told of. That of a secret has lost the mark
    /// that kept it out of sight, so the clipboard reads as empty instead.
    /// `taken` says that the copy last told to the watch was read.
    fn changed(&mut self, mimes: Vec<String>, own: bool, taken: bool, at: Instant) {
        self.own = own;
        let before = std::mem::replace(&mut self.mimes, mimes);
        let went = self.went.take();
        if own {
            self.mimes.clear();
            self.report = None;
        } else if self.mimes.is_empty() {
            let taken = taken && matches!(self.report, None | Some(Report::Quiet));
            self.report = Some(if is_secret(&before) {
                Report::Look
            } else {
                Report::Quiet
            });
            self.went = Some(Went {
                mimes: before,
                at,
                taken,
            });
        } else if let Some(went) = went
            && at.duration_since(went.at) <= TAKEOVER
            && kept_mime(&went.mimes).is_some_and(|kept| self.mimes == [kept])
        {
            let secret = is_secret(&went.mimes);
            if secret {
                self.mimes.clear();
            }
            self.report = Some(if secret || !went.taken {
                Report::Look
            } else {
                Report::Quiet
            });
        } else {
            self.report = Some(Report::Copy);
        }
    }

    /// Whether the owner found as a session opened may be Mutter's copy of a text whose owner went
    /// before: one type alone, and the one it keeps texts under.
    fn may_hide_a_secret(&self) -> bool {
        matches!(self.mimes.as_slice(), [one] if one.starts_with("text/plain") && kept_mime(&self.mimes).is_some())
    }
}

/// What a session's signals and the hub have for the worker.
enum Event {
    Owner {
        mimes: Vec<String>,
        own: bool,
    },
    Transfer {
        mime: String,
        serial: u32,
    },
    /// The hub has a change or a read for Mutter.
    Work,
    Ended,
}

/// The clipboard methods of Mutter's session, and its signals in the order it sent them. Each
/// call returns with the signals sent before its reply queued.
trait Bus {
    /// `EnableClipboard`, taking the selection with `mimes` at once where there are any.
    fn enable(&mut self, mimes: &[String]) -> Result<(), String>;
    /// `SetSelection`; no mimes drop this session's selection.
    fn select(&mut self, mimes: &[String]) -> Result<(), String>;
    /// `SelectionRead`: the pipe the selection's content comes through.
    fn read(&mut self, mime: &str) -> Result<OwnedFd, String>;
    /// `SelectionWrite`: the pipe the content asked for under `serial` goes into.
    fn transfer(&mut self, serial: u32) -> Result<OwnedFd, String>;
    /// `SelectionWriteDone` for `serial`, to be called from any thread.
    fn finisher(&self, serial: u32) -> Box<dyn FnOnce(bool) + Send>;
    /// The next event. Without `wait`, None where nothing is there yet.
    fn next(&mut self, hub: &Hub, link: &Arc<Link>, wait: bool) -> Option<Event>;
    /// The next signal already there.
    fn ready(&mut self) -> Option<Event>;
}

/// The worker of one session: enables its clipboard once that is allowed, then carries changes,
/// reads, and pastes until the session ends.
fn carry(hub: &Arc<Hub>, link: &Arc<Link>, bus: impl Bus) {
    if hub.wait_allowed(link) {
        let mut worker = Worker {
            hub,
            link,
            bus,
            owner: Owner::default(),
            offered: None,
            copy: None,
            pastes: Arc::default(),
            ended: false,
        };
        match worker.begin() {
            Ok(()) => {
                println!("[Clipboard] Mutter's session carries the clipboard.");
                while worker.step() {}
            }
            Err(e) if !worker.ended => hub.refuse(link, e),
            Err(_) => {}
        }
    }
    hub.detach(link);
}

struct Worker<'a, B: Bus> {
    hub: &'a Arc<Hub>,
    link: &'a Arc<Link>,
    bus: B,
    owner: Owner,
    /// The selection Mutter was last given.
    offered: Option<Offer>,
    /// The type Mutter is about to fetch for the copy it keeps of `offered`.
    copy: Option<String>,
    /// How many pastes are being served.
    pastes: Arc<AtomicUsize>,
    ended: bool,
}

impl<B: Bus> Worker<'_, B> {
    /// Enable the clipboard with whatever this side has waiting. A selection the last session
    /// held is offered again where the desktop has nothing newer; what the desktop holds
    /// otherwise was there before this session, so it is no copy to report, and where it may be
    /// what Mutter kept of a secret it is not read at all.
    fn begin(&mut self) -> Result<(), String> {
        if let Some((no, Todo::Offer, Some(offer))) = self.hub.todo(self.link) {
            let enabled = self.offer(&offer, true);
            self.drain();
            if !self.ended {
                self.hub.settled(self.link, no, enabled.clone());
            }
            return enabled;
        }
        let enabled = self.bus.enable(&[]);
        self.drain();
        enabled?;
        let ours = {
            let s = self.hub.lock();
            s.ours.clone().filter(|_| s.todo.is_none())
        };
        match ours {
            Some(ours) if self.holds_copy_of(&ours) => self.offer(&ours, false)?,
            _ if self.owner.may_hide_a_secret() => {
                self.owner.mimes.clear();
                self.owner.report = Some(Report::Look);
            }
            Some(_) => {}
            None if self.owner.report.is_some() => self.owner.report = Some(Report::Look),
            None => {}
        }
        Ok(())
    }

    /// One event, or, once no more are there, the report of those before. False once the session
    /// has ended.
    fn step(&mut self) -> bool {
        match self
            .bus
            .next(self.hub, self.link, self.owner.report.is_none())
        {
            Some(Event::Work) => self.work(),
            Some(event) => self.event(event),
            None => {
                if let Some(report) = self.owner.report.take()
                    && self
                        .hub
                        .desktop_holds(self.link, self.owner.mimes.clone(), report)
                {
                    self.offered = None;
                    self.copy = None;
                }
            }
        }
        !self.ended
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Owner { mimes, own } => {
                let taken = {
                    let s = self.hub.lock();
                    s.taken == s.copies
                };
                self.owner.changed(mimes, own, taken, Instant::now());
            }
            Event::Transfer { mime, serial } => self.paste(mime, serial),
            Event::Work => {}
            Event::Ended => self.ended = true,
        }
    }

    /// Take in the signals a call left queued.
    fn drain(&mut self) {
        while let Some(event) = self.bus.ready() {
            self.event(event);
        }
    }

    /// The hub's change, or else its read. A change the session ended under stays with the hub.
    fn work(&mut self) {
        if let Some((no, todo, ours)) = self.hub.todo(self.link) {
            let outcome = match (todo, ours) {
                (Todo::Offer, Some(offer)) => self.offer(&offer, false),
                _ => self.clear(),
            };
            self.drain();
            if !self.ended {
                self.hub.settled(self.link, no, outcome);
            }
            return;
        }
        if std::mem::take(&mut self.hub.lock().recheck) && !self.owner.own {
            self.owner.report.get_or_insert(Report::Look);
            return;
        }
        let read = self.hub.lock().read.take();
        if let Some((mime, reply)) = read {
            let _ = reply.try_send(self.bus.read(&mime));
        }
    }

    /// Take the selection with `offer`, as part of enabling the clipboard where `enable`: Mutter
    /// announces that change of owner to every session but the one it enables.
    fn offer(&mut self, offer: &Offer, enable: bool) -> Result<(), String> {
        let mimes = offer.mimes();
        self.copy = kept_mime(&mimes).map(str::to_string);
        self.offered = Some(offer.clone());
        if enable {
            self.bus.enable(&mimes)?;
            self.owner.changed(Vec::new(), true, false, Instant::now());
            return Ok(());
        }
        self.bus.select(&mimes)
    }

    /// Empty the clipboard, whoever holds it, without Mutter's copy taking its place. What these
    /// two calls change is no news to the watch.
    fn clear(&mut self) -> Result<(), String> {
        self.offered = None;
        self.copy = None;
        self.bus.select(&[BLANK.to_string()])?;
        self.bus.select(&[])?;
        self.drain();
        if !self.owner.own && self.owner.mimes.is_empty() {
            self.owner.report = None;
            self.owner.went = None;
        }
        Ok(())
    }

    /// Whether the desktop holds nothing, or only Mutter's copy of `ours`: another program may
    /// have copied while no session was open, and its copy is newer.
    fn holds_copy_of(&mut self, ours: &Offer) -> bool {
        let kept = match self.owner.mimes.as_slice() {
            [] => return true,
            [one] if kept_mime(&ours.mimes()) == Some(one) => one.clone(),
            _ => return false,
        };
        let copy = self
            .bus
            .read(&kept)
            .and_then(|fd| read_fd_within(&fd, COMPARE_IDLE, COMPARE_TOTAL, READ_CAP_MAX));
        copy.is_ok_and(|copy| {
            ours.get(&kept).is_some_and(|data| {
                copy == data || copy.len() == KEPT_TEXT && data.starts_with(&copy)
            })
        })
    }

    /// Serve `mime` of this side's selection on a thread of its own. A type it does not have, and
    /// one paste too many at once, get an end of data right away.
    fn paste(&mut self, mime: String, serial: u32) {
        // Refused where a newer selection canceled the request, which then was not the fetch of
        // that selection's copy either.
        let Ok(fd) = self.bus.transfer(serial) else {
            return;
        };
        let for_copy = self.copy.as_ref() == Some(&mime);
        if for_copy {
            self.copy = None;
        }
        let done = self.bus.finisher(serial);
        let offer = self
            .offered
            .clone()
            .filter(|o| o.get(&mime).is_some())
            .filter(|_| self.pastes.load(Ordering::Acquire) < PASTES_MAX);
        let Some(offer) = offer else {
            drop(fd);
            done(false);
            return;
        };
        let serving = Serving::begin(&self.pastes);
        let hub = self.hub.clone();
        let _ = std::thread::Builder::new()
            .name("pf-mutter-paste".into())
            .spawn(move || {
                let _serving = serving;
                let data = offer.get(&mime).unwrap_or_default();
                let sent = write_fd_all(&fd, data, IO_TIMEOUT).is_ok();
                // Closed before it counts as served, so the paster has seen the end by then.
                drop(fd);
                if sent && !for_copy {
                    hub.count_served(offer.no, mime);
                }
                done(sent);
            });
    }
}

/// One paste being served, counted until dropped.
struct Serving(Arc<AtomicUsize>);

impl Serving {
    fn begin(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::AcqRel);
        Serving(count.clone())
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// [`Bus`] over the session's own D-Bus connection.
struct MutterBus {
    remote: Proxy<'static>,
    signals: Signals,
}

/// The session's signals: one stream of them all, since two would lose the order between a change
/// of owner and the transfers that follow it.
struct Signals {
    stream: SignalStream<'static>,
    queue: VecDeque<Event>,
    ended: bool,
}

impl Signals {
    /// Queue every signal that is there, and have `cx` woken for the next.
    fn gather(&mut self, cx: &mut Context<'_>) {
        while !self.ended {
            let event = match Pin::new(&mut self.stream).poll_next(cx) {
                Poll::Pending => return,
                Poll::Ready(Some(message)) => signal(&message),
                Poll::Ready(None) => Some(Event::Ended),
            };
            let Some(event) = event else { continue };
            self.ended = matches!(event, Event::Ended);
            if self.ended || self.queue.len() < SIGNALS_MAX {
                self.queue.push_back(event);
            }
        }
    }
}

/// The event a signal of Mutter's session stands for, if it concerns the clipboard.
fn signal(message: &Message) -> Option<Event> {
    let header = message.header();
    match header.member()?.as_str() {
        "SelectionOwnerChanged" => {
            let (options,): (HashMap<String, OwnedVariant>,) = message.body().deserialize().ok()?;
            Some(owner_event(&options))
        }
        "SelectionTransfer" => {
            let (mime, serial) = message.body().deserialize().ok()?;
            Some(Event::Transfer { mime, serial })
        }
        "Closed" => Some(Event::Ended),
        _ => None,
    }
}

/// The owner a `SelectionOwnerChanged` signal names; without types nothing is copied.
fn owner_event(options: &HashMap<String, OwnedVariant>) -> Event {
    let mut mimes = Vec::new();
    if let Some(v) = options.get("mime-types") {
        strings(v, &mut mimes);
    }
    Event::Owner {
        mimes,
        own: matches!(
            options.get("session-is-owner").map(|v| &**v),
            Some(Variant::Bool(true))
        ),
    }
}

/// The strings in `v`: Mutter documents an array of them and sends a structure holding one.
fn strings(v: &Variant<'_>, out: &mut Vec<String>) {
    match v {
        Variant::Str(s) if out.len() < MIMES_MAX => out.push(s.to_string()),
        Variant::Array(a) => a.iter().for_each(|v| strings(v, out)),
        Variant::Structure(s) => s.fields().iter().for_each(|v| strings(v, out)),
        Variant::Variant(v) => strings(v, out),
        _ => {}
    }
}

impl MutterBus {
    fn new(remote: Proxy<'static>) -> Result<Self, String> {
        let stream = zbus::block_on(remote.receive_all_signals()).map_err(|e| e.to_string())?;
        Ok(MutterBus {
            remote,
            signals: Signals {
                stream,
                queue: VecDeque::new(),
                ended: false,
            },
        })
    }

    /// Call `method`, gathering signals until the reply is in and once more after it.
    fn call<B>(&mut self, method: &'static str, body: &B) -> Result<Message, String>
    where
        B: serde::Serialize + zbus::DynamicType,
    {
        let Self { remote, signals } = self;
        zbus::block_on(async {
            let mut reply = pin!(remote.call_method(method, body));
            std::future::poll_fn(|cx| {
                signals.gather(cx);
                let reply = reply.as_mut().poll(cx);
                if reply.is_ready() {
                    signals.gather(cx);
                }
                reply
            })
            .await
        })
        .map_err(|e| format!("Mutter {method}: {e}"))
    }

    fn call_with_mimes(&mut self, method: &'static str, mimes: &[String]) -> Result<(), String> {
        let mut options: HashMap<&str, Variant<'_>> = HashMap::new();
        if !mimes.is_empty() {
            options.insert("mime-types", Variant::from(mimes.to_vec()));
        }
        self.call(method, &(options,)).map(drop)
    }

    fn call_for_pipe<B>(&mut self, method: &'static str, body: &B) -> Result<OwnedFd, String>
    where
        B: serde::Serialize + zbus::DynamicType,
    {
        let fd: zbus::OwnedFd = self
            .call(method, body)?
            .body()
            .deserialize()
            .map_err(|e| format!("Mutter {method}: {e}"))?;
        Ok(fd.into())
    }
}

impl Bus for MutterBus {
    fn enable(&mut self, mimes: &[String]) -> Result<(), String> {
        self.call_with_mimes("EnableClipboard", mimes)
    }

    fn select(&mut self, mimes: &[String]) -> Result<(), String> {
        self.call_with_mimes("SetSelection", mimes)
    }

    fn read(&mut self, mime: &str) -> Result<OwnedFd, String> {
        self.call_for_pipe("SelectionRead", &(mime,))
    }

    fn transfer(&mut self, serial: u32) -> Result<OwnedFd, String> {
        self.call_for_pipe("SelectionWrite", &(serial,))
    }

    fn finisher(&self, serial: u32) -> Box<dyn FnOnce(bool) + Send> {
        let remote = self.remote.clone();
        Box::new(move |sent| {
            let _ = zbus::block_on(remote.call_noreply("SelectionWriteDone", &(serial, sent)));
        })
    }

    fn next(&mut self, hub: &Hub, link: &Arc<Link>, wait: bool) -> Option<Event> {
        if let Some(event) = self.signals.queue.pop_front() {
            return Some(event);
        }
        let signals = &mut self.signals;
        zbus::block_on(std::future::poll_fn(|cx| {
            // Before the checks, so a change made right after them still wakes this.
            *link.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
            if link.stopped() || signals.ended {
                return Poll::Ready(Some(Event::Ended));
            }
            if hub.has_work(link) {
                return Poll::Ready(Some(Event::Work));
            }
            signals.gather(cx);
            match signals.queue.pop_front() {
                None if wait => Poll::Pending,
                event => Poll::Ready(event),
            }
        }))
    }

    fn ready(&mut self) -> Option<Event> {
        self.signals.gather(&mut Context::from_waker(Waker::noop()));
        self.signals.queue.pop_front()
    }
}

#[cfg(test)]
#[path = "mutterclip_tests.rs"]
mod tests;
