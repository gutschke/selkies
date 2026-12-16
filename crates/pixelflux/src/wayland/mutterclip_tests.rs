//! The clipboard worker against a stand-in for Mutter 50's remote-desktop session and the
//! clipboard manager behind it, in the order Mutter sends its signals.

use std::io::{Read, Write};

use zbus::Type as _;
use zbus::wire::StructureBuilder;

use super::*;

/// Who owns the stand-in's selection, and what reading it gives.
#[derive(Clone)]
enum Owned {
    Nobody,
    Session(Vec<String>),
    Program(Vec<Entry>),
}

/// Where the pipe of a granted transfer goes: the program that pastes.
type Paster = mpsc::Sender<OwnedFd>;

struct DeskState {
    owned: Owned,
    enabled: bool,
    ended: bool,
    /// Mutter's copy of the selection.
    kept: Option<Entry>,
    events: VecDeque<Event>,
    serial: u32,
    asked: HashMap<u32, Paster>,
    calls: Vec<String>,
    /// A program that never writes what it is asked for.
    hung: bool,
    /// The session's worker is kept from its events and its work.
    stalled: bool,
    /// Write ends held open by such a program.
    held_open: Vec<OwnedFd>,
}

/// Mutter's selection, its clipboard manager, and one session on them.
#[derive(Clone)]
struct Desk(Arc<Mutex<DeskState>>);

impl Desk {
    fn new() -> Self {
        Desk(Arc::new(Mutex::new(DeskState {
            owned: Owned::Nobody,
            enabled: false,
            ended: false,
            kept: None,
            events: VecDeque::new(),
            serial: 0,
            asked: HashMap::new(),
            calls: Vec::new(),
            hung: false,
            stalled: false,
            held_open: Vec::new(),
        })))
    }

    fn lock(&self) -> MutexGuard<'_, DeskState> {
        self.0.lock().unwrap()
    }

    /// Change the owner: the session hears of it, then the clipboard manager fetches its copy.
    fn own(&self, owned: Owned) {
        let mut d = self.lock();
        d.owned = owned.clone();
        let (mimes, own) = match &owned {
            Owned::Nobody => (Vec::new(), false),
            Owned::Session(m) => (m.clone(), true),
            Owned::Program(e) => (e.iter().map(|(m, _)| m.clone()).collect(), false),
        };
        if d.enabled {
            d.events.push_back(Event::Owner {
                mimes: mimes.clone(),
                own,
            });
        }
        match owned {
            Owned::Nobody => {
                if let Some(kept) = d.kept.clone() {
                    drop(d);
                    self.own(Owned::Program(vec![kept]));
                }
            }
            Owned::Session(_) => {
                d.kept = None;
                let Some(best) = kept_mime(&mimes).map(str::to_string) else {
                    return;
                };
                let pipe = ask(&mut d, &best);
                drop(d);
                let me = self.clone();
                std::thread::spawn(move || {
                    if let Ok(fd) = pipe.recv() {
                        let mut data = Vec::new();
                        let _ = std::fs::File::from(fd)
                            .take(KEPT_TEXT as u64)
                            .read_to_end(&mut data);
                        me.lock().kept = Some((best, data));
                    }
                });
            }
            Owned::Program(e) => {
                d.kept = kept_mime(&mimes)
                    .and_then(|best| e.iter().find(|(m, _)| m == best))
                    .cloned();
            }
        }
    }

    /// A program of the desktop copies.
    fn copy(&self, entries: &[(&str, &[u8])]) {
        self.own(Owned::Program(owned(entries)));
    }

    /// A program pastes this session's selection as `mime`: the pipe it gets.
    fn paste(&self, mime: &str) -> mpsc::Receiver<OwnedFd> {
        ask(&mut self.lock(), mime)
    }

    /// What pasting gives a program: this session's data, or the owning program's.
    fn pasted(&self, mime: &str) -> Vec<u8> {
        let owned = self.lock().owned.clone();
        match owned {
            Owned::Nobody => Vec::new(),
            Owned::Program(e) => e
                .into_iter()
                .find(|(m, _)| m == mime)
                .map(|(_, d)| d)
                .unwrap_or_default(),
            Owned::Session(_) => {
                let mut data = Vec::new();
                let fd = self
                    .paste(mime)
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                std::fs::File::from(fd).read_to_end(&mut data).unwrap();
                data
            }
        }
    }

    /// The session ends, as the stop button ends it: its source goes after its signals did.
    fn end(&self) {
        {
            let mut d = self.lock();
            d.enabled = false;
            d.ended = true;
            d.events.push_back(Event::Ended);
        }
        if matches!(self.lock().owned, Owned::Session(_)) {
            self.own(Owned::Nobody);
        }
    }

    fn calls(&self) -> Vec<String> {
        self.lock().calls.clone()
    }
}

fn ask(d: &mut DeskState, mime: &str) -> mpsc::Receiver<OwnedFd> {
    let (tx, rx) = mpsc::channel();
    d.serial += 1;
    let serial = d.serial;
    d.asked.insert(serial, tx);
    d.events.push_back(Event::Transfer {
        mime: mime.to_string(),
        serial,
    });
    rx
}

impl Bus for Desk {
    fn enable(&mut self, mimes: &[String]) -> Result<(), String> {
        self.lock()
            .calls
            .push(format!("enable {}", mimes.join(",")));
        if mimes.is_empty() {
            // Announced before the owner's changes are followed, as Mutter does.
            let owned = self.lock().owned.clone();
            if let Owned::Program(e) = owned {
                self.lock().events.push_back(Event::Owner {
                    mimes: e.into_iter().map(|(m, _)| m).collect(),
                    own: false,
                });
            }
        } else {
            self.own(Owned::Session(mimes.to_vec()));
        }
        self.lock().enabled = true;
        Ok(())
    }

    fn select(&mut self, mimes: &[String]) -> Result<(), String> {
        {
            let mut d = self.lock();
            if d.ended {
                // Mutter's `Closed` comes ahead of the refusal.
                d.events.push_back(Event::Ended);
                return Err("no such session".into());
            }
            d.calls.push(format!("select {}", mimes.join(",")));
            d.asked.clear();
        }
        if !mimes.is_empty() {
            self.own(Owned::Session(mimes.to_vec()));
        } else if matches!(self.lock().owned, Owned::Session(_)) {
            self.own(Owned::Nobody);
        }
        Ok(())
    }

    fn read(&mut self, mime: &str) -> Result<OwnedFd, String> {
        let mut d = self.lock();
        d.calls.push(format!("read {mime}"));
        let Owned::Program(entries) = &d.owned else {
            return Err("Tried to read own selection".into());
        };
        let data = entries
            .iter()
            .find(|(m, _)| m == mime)
            .map(|(_, data)| data.clone())
            .unwrap_or_default();
        let (rd, wr) = std::io::pipe().unwrap();
        if d.hung {
            d.held_open.push(wr.into());
        } else {
            std::thread::spawn(move || {
                let mut wr = wr;
                let _ = wr.write_all(&data);
            });
        }
        Ok(rd.into())
    }

    fn transfer(&mut self, serial: u32) -> Result<OwnedFd, String> {
        let paster = self.lock().asked.remove(&serial).ok_or("no such request")?;
        let (rd, wr) = std::io::pipe().unwrap();
        let _ = paster.send(rd.into());
        Ok(wr.into())
    }

    fn finisher(&self, _serial: u32) -> Box<dyn FnOnce(bool) + Send> {
        Box::new(|_| {})
    }

    fn next(&mut self, hub: &Hub, link: &Arc<Link>, wait: bool) -> Option<Event> {
        loop {
            if self.lock().stalled {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            if let Some(event) = self.ready() {
                return Some(event);
            }
            if link.stopped() {
                return Some(Event::Ended);
            }
            if hub.has_work(link) {
                return Some(Event::Work);
            }
            if !wait {
                return None;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn ready(&mut self) -> Option<Event> {
        self.lock().events.pop_front()
    }
}

fn owned(entries: &[(&str, &[u8])]) -> Vec<Entry> {
    entries
        .iter()
        .map(|(m, d)| ((*m).to_string(), d.to_vec()))
        .collect()
}

/// A hub whose watch records what it is told.
struct Rig {
    hub: Arc<Hub>,
    told: Arc<Mutex<Vec<Vec<String>>>>,
}

impl Rig {
    fn new() -> Self {
        let rig = Rig {
            hub: Arc::default(),
            told: Arc::default(),
        };
        rig.hub.allow();
        let told = rig.told.clone();
        rig.hub
            .watch(Arc::new(move |m: Vec<String>| told.lock().unwrap().push(m)));
        rig
    }

    fn session(&self, desk: &Desk) -> ClipboardLink {
        let link = Arc::new(Link::default());
        self.hub.attach(&link);
        let (hub, worker, bus) = (self.hub.clone(), link.clone(), desk.clone());
        std::thread::spawn(move || carry(&hub, &worker, bus));
        self.settle();
        ClipboardLink {
            hub: self.hub.clone(),
            link,
        }
    }

    /// Let the worker go through everything there is.
    fn settle(&self) {
        std::thread::sleep(Duration::from_millis(150));
    }

    fn told(&self) -> Vec<Vec<String>> {
        self.settle();
        std::mem::take(&mut *self.told.lock().unwrap())
    }
}

fn eventually(what: &str, holds: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !holds() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

const UTF8: &str = "text/plain;charset=utf-8";
const HINT: &str = "x-kde-passwordManagerHint";
const COPY: &[(&str, &[u8])] = &[(UTF8, b"ours"), ("text/html", b"<b>ours</b>")];

#[test]
fn a_copy_in_the_desktop_is_reported_and_read() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    desk.copy(&[(UTF8, "h\u{e9}llo \u{1f600}".as_bytes())]);
    assert_eq!(rig.told(), [[UTF8]]);
    assert_eq!(rig.hub.types().unwrap(), [UTF8]);
    assert_eq!(
        rig.hub.read(UTF8).unwrap().unwrap(),
        "h\u{e9}llo \u{1f600}".as_bytes()
    );
    assert_eq!(rig.hub.read("image/png").unwrap(), None);
}

#[test]
fn a_write_is_pasted_by_the_desktop_and_never_reported_back() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    let large = vec![b'x'; 1 << 20];
    rig.hub
        .write(owned(&[("image/png", &large), (UTF8, b"two")]))
        .unwrap();
    rig.hub
        .write(owned(&[("image/png", &large), (UTF8, b"three")]))
        .unwrap();
    assert_eq!(desk.pasted("image/png"), large);
    assert_eq!(desk.pasted(UTF8), b"three");
    assert_eq!(desk.pasted("text/html"), b"", "a type never offered");
    assert!(rig.told().is_empty(), "an echo of this side's own writes");
}

/// Mutter refuses to read a session its own selection, which the typing route has to put back.
#[test]
fn this_sides_own_selection_reads_back_without_asking_mutter() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    rig.hub.write(owned(COPY)).unwrap();
    assert_eq!(rig.hub.types().unwrap(), [UTF8, "text/html"]);
    assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"ours");
    assert!(!desk.calls().iter().any(|c| c.starts_with("read")));
}

/// The typing route restores the clipboard once its text was served: Mutter's own fetch counted
/// as one would have it restored before the application pastes.
#[test]
fn only_a_paste_counts_as_served_and_not_mutters_own_copy() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    for _ in 0..2 {
        rig.hub.write(owned(COPY)).unwrap();
        eventually("Mutter's copy", || desk.lock().kept.is_some());
        rig.settle();
        assert!(rig.hub.served(0, Duration::ZERO).is_empty());
        desk.pasted(UTF8);
        assert_eq!(rig.hub.served(0, Duration::from_secs(5)), [UTF8]);
    }
}

#[test]
fn a_clear_leaves_nothing_to_paste_though_mutter_keeps_copies() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    rig.hub.write(owned(COPY)).unwrap();
    eventually("Mutter's copy", || desk.lock().kept.is_some());
    rig.hub.clear().unwrap();
    assert!(matches!(desk.lock().owned, Owned::Nobody));
    assert!(rig.hub.types().unwrap().is_empty());
    assert!(rig.told().is_empty());

    desk.copy(&[(UTF8, b"theirs")]);
    rig.told();
    rig.hub.clear().unwrap();
    assert!(
        matches!(desk.lock().owned, Owned::Nobody),
        "a program's selection goes as well"
    );
}

/// A program that quits leaves its selection to Mutter's copy of it, which nobody copied.
#[test]
fn mutters_copy_taking_over_is_no_new_copy() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    desk.copy(&[(UTF8, b"theirs"), ("text/html", b"<i>theirs</i>")]);
    assert_eq!(rig.told().len(), 1);
    assert!(rig.hub.read("text/html").unwrap().is_some());
    desk.own(Owned::Nobody);
    assert!(
        rig.told().is_empty(),
        "Mutter's copy has the text alone, and the watch had it all"
    );
    assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"theirs");
    desk.copy(&[(UTF8, b"theirs")]);
    assert_eq!(rig.told(), [[UTF8]], "a copy of the same type is one again");
}

/// A program that quits before its copy was read leaves Mutter's copy as all there is to read,
/// whether the watch was told of the original in time or not.
#[test]
fn a_copy_whose_owner_quit_before_it_was_read_is_looked_at() {
    let full: &[(&str, &[u8])] = &[(UTF8, b"theirs"), ("text/html", b"<i>theirs</i>")];
    for told in [false, true] {
        let (rig, desk) = (Rig::new(), Desk::new());
        let _session = rig.session(&desk);
        desk.copy(full);
        if told {
            assert_eq!(rig.told(), [[UTF8, "text/html"]]);
        }
        desk.own(Owned::Nobody);
        let last = rig.told().pop();
        assert_eq!(last, Some(Vec::new()), "told {told}");
        assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"theirs");
    }
}

/// Mutter's copy of a password has lost the mark that keeps it out of the page's sight.
#[test]
fn a_secret_its_owner_took_back_stays_gone() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    desk.copy(&[(UTF8, b"hunter2"), (HINT, b"secret")]);
    rig.told();
    desk.own(Owned::Nobody);
    assert!(rig.told().iter().all(Vec::is_empty));
    assert!(rig.hub.types().unwrap().is_empty());
    assert_eq!(rig.hub.read(UTF8).unwrap(), None);
}

/// The next session finds Mutter's copy of that password with nothing to say what it is, whether
/// this side still holds an older selection or not.
#[test]
fn a_secret_its_owner_took_back_stays_gone_for_the_next_session() {
    for older in [false, true] {
        let (rig, desk) = (Rig::new(), Desk::new());
        let first = rig.session(&desk);
        if older {
            rig.hub.write(owned(COPY)).unwrap();
            desk.end();
            rig.settle();
        } else {
            desk.copy(&[(UTF8, b"hunter2"), (HINT, b"secret")]);
            desk.own(Owned::Nobody);
            desk.end();
        }
        drop(first);
        rig.told();

        let next = Desk::new();
        next.copy(&[(UTF8, b"hunter2"), (HINT, b"secret")]);
        next.own(Owned::Nobody);
        let _second = rig.session(&next);
        assert!(rig.told().iter().all(Vec::is_empty), "older {older}");
        assert!(rig.hub.types().unwrap().is_empty(), "older {older}");
        assert_eq!(rig.hub.read(UTF8).unwrap(), None, "older {older}");
        next.copy(&[(UTF8, b"theirs")]);
        assert_eq!(rig.told(), [[UTF8]], "what is copied next is told");
    }
}

/// A write the worker did not get to in time failed for its caller, so it never happens, and the
/// clipboard stays what it was, or what the desktop made it meanwhile.
#[test]
fn a_write_that_timed_out_is_withdrawn() {
    for meanwhile in [false, true] {
        let (rig, desk) = (Rig::new(), Desk::new());
        let _session = rig.session(&desk);
        desk.copy(&[(UTF8, b"theirs")]);
        rig.told();
        desk.lock().stalled = true;
        assert!(rig.hub.write(owned(COPY)).is_err());
        if meanwhile {
            desk.copy(&[(UTF8, b"newer")]);
        }
        desk.lock().stalled = false;
        rig.settle();
        let want: &[u8] = if meanwhile { b"newer" } else { b"theirs" };
        assert_eq!(desk.pasted(UTF8), want);
        assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), want);
        rig.hub.write(owned(COPY)).unwrap();
        assert_eq!(desk.pasted(UTF8), b"ours", "the next write is made");
    }
}

#[test]
fn a_session_that_ends_leaves_this_sides_selection_to_the_next() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let first = rig.session(&desk);
    rig.hub.write(owned(COPY)).unwrap();
    eventually("Mutter's copy", || desk.lock().kept.is_some());
    desk.end();
    rig.settle();
    drop(first);

    let next = Desk::new();
    let left = desk.lock().owned.clone();
    next.own(left);
    let _second = rig.session(&next);
    rig.settle();
    assert_eq!(next.pasted("text/html"), b"<b>ours</b>", "every flavor");
    assert!(rig.told().is_empty(), "nobody copied anything");
}

#[test]
fn a_copy_made_between_two_sessions_is_kept_and_reported() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let first = rig.session(&desk);
    rig.hub.write(owned(COPY)).unwrap();
    desk.end();
    rig.settle();
    drop(first);

    let next = Desk::new();
    next.copy(&[(UTF8, b"theirs"), ("text/plain", b"theirs")]);
    let _second = rig.session(&next);
    assert_eq!(rig.told(), [[UTF8, "text/plain"]]);
    assert_eq!(next.pasted(UTF8), b"theirs");
    assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"theirs");
}

/// What the desktop held before the session opened is for the watch to compare, not a copy.
#[test]
fn a_selection_older_than_the_session_is_not_reported_as_a_copy() {
    let (rig, desk) = (Rig::new(), Desk::new());
    desk.copy(&[(UTF8, b"theirs"), ("text/plain", b"theirs")]);
    let _session = rig.session(&desk);
    assert_eq!(rig.told(), [Vec::<String>::new()]);
    assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"theirs");
}

#[test]
fn a_write_without_a_session_waits_for_the_next_one() {
    let (rig, desk) = (Rig::new(), Desk::new());
    desk.copy(&[(UTF8, b"older")]);
    rig.hub.write(owned(&[(UTF8, b"old")])).unwrap();
    rig.hub.write(owned(COPY)).unwrap();
    assert_eq!(rig.hub.read(UTF8).unwrap().unwrap(), b"ours");
    let _session = rig.session(&desk);
    rig.settle();
    assert_eq!(desk.calls(), [format!("enable {UTF8},text/html")]);
    assert_eq!(desk.pasted(UTF8), b"ours");
    assert!(rig.told().is_empty());
}

/// A change the session ends under is neither lost nor reported as failed.
#[test]
fn a_write_the_session_ends_under_goes_to_the_next() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _first = rig.session(&desk);
    {
        let mut d = desk.lock();
        d.ended = true;
        d.enabled = false;
    }
    rig.hub.write(owned(COPY)).unwrap();
    let next = Desk::new();
    let _second = rig.session(&next);
    assert_eq!(next.pasted(UTF8), b"ours");
}

#[test]
fn a_clipboard_not_allowed_is_never_enabled() {
    let (hub, desk) = (Arc::new(Hub::default()), Desk::new());
    let rig = Rig {
        hub,
        told: Arc::default(),
    };
    let _session = rig.session(&desk);
    assert!(rig.hub.write(owned(COPY)).is_err());
    desk.copy(&[(UTF8, b"theirs")]);
    rig.settle();
    assert!(rig.hub.types().unwrap().is_empty());
    assert_eq!(rig.hub.read(UTF8).unwrap(), None);
    assert!(desk.calls().is_empty(), "{:?}", desk.calls());
    rig.hub.allow();
    eventually("the session open now is enabled", || {
        desk.calls() == ["enable "]
    });
}

/// Programs that ask for the clipboard and never take it hold neither the worker nor, past a
/// number of them, any more memory.
#[test]
fn hung_pasters_hold_up_nothing_and_are_bounded() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    let large = vec![b'x'; 4 << 20];
    rig.hub
        .write(owned(&[("image/x-own", &large), (UTF8, b"small")]))
        .unwrap();
    let mut hung: Vec<OwnedFd> = (0..PASTES_MAX - 1)
        .map(|_| desk.paste("image/x-own").recv().unwrap())
        .collect();
    rig.settle();
    assert_eq!(desk.pasted(UTF8), b"small", "served beside the hung ones");
    rig.settle();
    hung.push(desk.paste("image/x-own").recv().unwrap());
    rig.settle();
    assert_eq!(desk.pasted(UTF8), b"", "one too many gets nothing at once");
    let start = Instant::now();
    rig.hub.write(owned(&[(UTF8, b"next")])).unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// A program that owns the clipboard and never answers costs its reader a bounded wait, and the
/// clipboard still changes meanwhile.
#[test]
fn a_hung_owner_fails_its_reader_alone() {
    let (rig, desk) = (Rig::new(), Desk::new());
    let _session = rig.session(&desk);
    desk.lock().hung = true;
    desk.copy(&[(UTF8, b"never")]);
    rig.settle();
    let hub = rig.hub.clone();
    let start = Instant::now();
    let reader = std::thread::spawn(move || hub.read(UTF8));
    rig.settle();
    rig.hub.write(owned(COPY)).unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(reader.join().unwrap().is_err());
    assert!(start.elapsed() < IO_TIMEOUT + Duration::from_secs(2));
}

#[test]
fn a_refused_clipboard_fails_until_another_session_opens() {
    let rig = Rig::new();
    let link = Arc::new(Link::default());
    rig.hub.attach(&link);
    rig.hub.refuse(&link, "no".into());
    assert!(rig.hub.write(owned(COPY)).is_err());
    assert!(rig.hub.types().is_err());
    let desk = Desk::new();
    let _session = rig.session(&desk);
    rig.hub.write(owned(COPY)).unwrap();
    assert_eq!(desk.pasted(UTF8), b"ours");
}

/// Mutter documents `mime-types` as an array of strings and sends a structure holding one.
#[test]
fn both_shapes_of_mutters_mime_list_are_read() {
    let list = Variant::from(vec![UTF8, "image/png"]);
    let wrapped = Variant::Structure(
        StructureBuilder::new()
            .append_field(list.try_clone().unwrap())
            .build()
            .unwrap(),
    );
    assert_eq!(wrapped.value_signature().to_string(), "(as)");
    assert_eq!(<Vec<&str>>::SIGNATURE.to_string(), "as");
    for (types, own) in [(list, true), (wrapped, false)] {
        let options = HashMap::from([
            (
                "mime-types".to_string(),
                OwnedVariant::try_from(types).unwrap(),
            ),
            ("session-is-owner".to_string(), OwnedVariant::from(own)),
        ]);
        let Event::Owner { mimes, own: said } = owner_event(&options) else {
            panic!("not a change of owner");
        };
        assert_eq!(
            (mimes.as_slice(), said),
            ([UTF8, "image/png"].map(String::from).as_slice(), own)
        );
    }
    assert!(matches!(
        owner_event(&HashMap::new()),
        Event::Owner { mimes, own: false } if mimes.is_empty()
    ));
}

/// Mutter ends a transfer by closing its pipe after 15 s, which reads like the end of the data:
/// one that trickles has to fail before that.
#[test]
fn a_trickling_source_fails_at_the_total_limit() {
    let (rd, mut wr) = std::io::pipe().unwrap();
    std::thread::spawn(move || {
        for _ in 0..100 {
            if wr.write_all(b"x").is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });
    let start = Instant::now();
    let read = read_fd_within(
        &rd.into(),
        Duration::from_millis(200),
        Duration::from_millis(300),
        READ_CAP_MAX,
    );
    assert!(read.is_err());
    assert!(start.elapsed() < Duration::from_millis(900));
}
