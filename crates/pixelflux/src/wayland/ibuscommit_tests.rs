/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};

use super::*;

const SHELL: &str = "/org/freedesktop/IBus/InputContext_7";
const FAKE: &str = "/org/freedesktop/IBus/InputContext_1";
const SHRUG: &str = "\u{1F937}\u{200D}\u{2642}\u{FE0F}";

/// The daemon's side: who has the focus, how it answers for the name, and what it was sent, with
/// what the program got in the order it did.
#[derive(Default)]
struct Daemon {
    focus: Option<&'static str>,
    answer: u32,
    /// The focus goes with the `n`-th question after the name.
    leaves: Option<u32>,
    /// It goes to another window at once.
    returns: bool,
    /// It answers nothing.
    stuck: bool,
    /// It gets stuck behind a text.
    jams: bool,
    /// The marks are registered, and the engine tells of them.
    registered: bool,
    tells: bool,
    /// The name is the picker's under test, and a mark was told to the one after it.
    named: bool,
    deaf: bool,
    /// A commit Mutter has not ended, and how many were dropped for the next.
    open: bool,
    dropped: u32,
    seen: Vec<String>,
    /// When each text came.
    came: Vec<Instant>,
    /// The `PanelExtension` events sent: the shortcut, and whether the engine is told.
    off: Vec<(String, bool)>,
    /// What was answered to a key no engine took.
    keys: Vec<bool>,
    conn: Option<Connection>,
}

type Shared = Arc<Mutex<Daemon>>;

fn daemon(focus: Option<&'static str>, answer: u32) -> (IBus, Shared) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let state = Arc::new(Mutex::new(Daemon {
        focus,
        answer,
        tells: true,
        ..Daemon::default()
    }));
    let d = state.clone();
    std::thread::spawn(move || zbus::block_on(answer_calls(theirs, d)));
    let to = connection::Builder::unix_stream(ours);
    let ibus = run(soon(), IBus::connect(to)).unwrap().unwrap();
    (ibus, state)
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(3)
}

/// A call of the daemon's to the picker.
async fn tell<B>(conn: &Connection, member: &str, body: &B)
where
    B: serde::Serialize + zbus::zvariant::DynamicType,
{
    let call = Message::method_call(PICKER_PATH, member)
        .interface(PANEL_IFACE)
        .build(body)
        .unwrap();
    conn.send(&call).await.unwrap();
}

/// A shortcut's event, as an engine sends it.
async fn press(conn: &Connection, name: &str) {
    let none = std::collections::HashMap::<&str, Variant<'_>>::new();
    let event = Variant::new(("IBusExtensionEvent", none, 1u32, name, true, false, ""));
    tell(conn, "PanelExtensionReceived", &(event,)).await;
}

async fn answer_calls(sock: UnixStream, state: Shared) -> Option<()> {
    let conn = connection::Builder::unix_stream(sock)
        .server(zbus::Guid::generate())
        .p2p()
        .build()
        .await
        .ok()?;
    state.lock().unwrap().conn = Some(conn.clone());
    let mut stream = MessageStream::from(&conn);
    let path = |path: &'static str| (zbus::ObjectPath::try_from(path).unwrap(),);
    loop {
        let message = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
            .await?
            .ok()?;
        while state.lock().unwrap().stuck {
            std::thread::sleep(Duration::from_millis(5));
        }
        let header = message.header();
        if message.message_type() == Type::MethodReturn {
            let answer = message.body().deserialize().unwrap();
            state.lock().unwrap().keys.push(answer);
            continue;
        }
        let member = header.member()?.to_string();
        let reply = || Message::method_return(&header);
        let answer = match member.as_str() {
            "Hello" => reply().build(&":1.9"),
            "RequestName" => {
                let (focus, answer) = {
                    let mut d = state.lock().unwrap();
                    d.seen.push("take".into());
                    d.named = OURS.contains(&d.answer);
                    (d.focus, d.answer)
                };
                let answered = reply().build(&answer).unwrap();
                conn.send(&answered).await.ok()?;
                if let Some(focus) = focus.filter(|_| answer == 1) {
                    tell(&conn, "FocusIn", &path(focus)).await;
                }
                continue;
            }
            "NameHasOwner" => {
                let (left, returns) = {
                    let mut d = state.lock().unwrap();
                    d.leaves = d.leaves.and_then(|n| n.checked_sub(1));
                    (d.leaves == Some(0), d.returns)
                };
                if left {
                    tell(&conn, "FocusOut", &path(SHELL)).await;
                }
                if left && returns {
                    tell(&conn, "FocusIn", &path(SHELL)).await;
                }
                reply().build(&true)
            }
            "ReleaseName" => {
                let mut d = state.lock().unwrap();
                d.seen.push("let go".into());
                d.named = false;
                reply().build(&1u32)
            }
            "Get" => reply().build(&(Variant::new(7u32),)),
            "PanelExtension" => {
                let body = message.body();
                let event: Variant<'_> = body.deserialize().unwrap();
                let Variant::Structure(event) = &event else {
                    panic!("{event:?}");
                };
                assert_eq!(event.signature().to_string(), "(sa{sv}usbbs)");
                let [
                    _,
                    _,
                    _,
                    Variant::Str(name),
                    Variant::Bool(false),
                    Variant::Bool(engine),
                    _,
                ] = event.fields()
                else {
                    panic!("{event:?}");
                };
                let off = (name.to_string(), *engine);
                state.lock().unwrap().off.push(off);
                continue;
            }
            "PanelExtensionRegisterKeys" => {
                let body = message.body();
                let keys: Variant<'_> = body.deserialize().unwrap();
                assert_eq!(keys.value_signature().to_string(), "a{sv}");
                let Variant::Dict(keys) = &keys else {
                    panic!("{keys:?}");
                };
                // As libibus does, which forgets a name that comes without keys.
                let on = |keys: &Variant<'_>| {
                    assert_eq!(keys.value_signature().to_string(), "av");
                    matches!(keys, Variant::Array(keys) if !keys.is_empty())
                };
                let mut on = keys.iter().map(|(_, keys)| match keys {
                    Variant::Variant(keys) => on(keys),
                    keys => on(keys),
                });
                state.lock().unwrap().registered = on.any(|on| on);
                continue;
            }
            "CommitText" => {
                let body = message.body();
                assert_eq!(body.signature().to_string(), "v");
                assert_eq!(header.path()?.as_str(), PICKER_PATH);
                assert_eq!(header.interface()?.as_str(), PANEL_IFACE);
                let text: Variant<'_> = body.deserialize().unwrap();
                let Variant::Structure(text) = &text else {
                    panic!("{text:?}");
                };
                assert_eq!(text.signature().to_string(), "(sa{sv}sv)");
                let Variant::Str(s) = &text.fields()[2] else {
                    panic!("{text:?}");
                };
                let mut d = state.lock().unwrap();
                d.seen.push(s.to_string());
                d.came.push(Instant::now());
                d.stuck |= d.jams;
                d.dropped += u32::from(std::mem::replace(&mut d.open, true));
                continue;
            }
            _ => continue,
        };
        conn.send(&answer.unwrap()).await.ok()?;
    }
}

/// A Shell that takes `busy` for each key it is handed, and answers at once meanwhile.
struct Shell {
    keys: mpsc::Sender<Result<u32, &'static str>>,
}

impl Shell {
    fn new(state: &Shared, busy: Duration) -> Self {
        let (keys, handed) = mpsc::channel::<Result<u32, &'static str>>();
        let state = state.clone();
        std::thread::spawn(move || {
            let mut slow = true;
            for key in handed {
                std::thread::sleep(busy);
                let mut d = state.lock().unwrap();
                match key {
                    Err(letter) => d.seen.push(letter.into()),
                    Ok(mark) => {
                        if d.registered && d.tells {
                            d.deaf |= !d.named;
                            let conn = d.conn.clone().unwrap();
                            zbus::block_on(press(&conn, &format!("{MARK}{mark}")));
                        }
                        // The release is passed on, behind the end of the commit before it, now
                        // ahead of the text that follows the mark, now after it.
                        drop(d);
                        slow = !slow;
                        if slow {
                            std::thread::sleep(busy);
                        }
                        state.lock().unwrap().open = false;
                    }
                }
            }
        });
        Self { keys }
    }

    fn commit(&self, ibus: &mut IBus, text: &str) -> Result<Option<String>, Failure> {
        self.commit_by(ibus, text, Instant::now() + LIMIT)
    }

    fn commit_by(
        &self,
        ibus: &mut IBus,
        text: &str,
        until: Instant,
    ) -> Result<Option<String>, Failure> {
        let desk = Desk {
            marks: &[0, 1, 2, 3],
            tap: &|keys| {
                keys.into_iter()
                    .for_each(|k| self.keys.send(Ok(k)).unwrap())
            },
            pause: Duration::ZERO,
            answer: &|_| Ok(()),
        };
        ibus.commit(text, &desk, until)
    }

    /// Behind a key sent `pause` too late for the text to follow at once, to a Shell whose `n`-th
    /// answer is `answer(n, until)`. Also when it gave each.
    fn commit_behind(
        &self,
        ibus: &mut IBus,
        text: &str,
        (pause, until): (Duration, Instant),
        answer: &dyn Fn(usize, Instant) -> Result<(), Failure>,
    ) -> (Result<Option<String>, Failure>, Vec<Instant>) {
        let answered = std::cell::RefCell::new(Vec::new());
        let desk = Desk {
            marks: &[0, 1, 2, 3],
            tap: &|keys| {
                keys.into_iter()
                    .for_each(|k| self.keys.send(Ok(k)).unwrap())
            },
            pause,
            answer: &|until| {
                let n = answered.borrow().len();
                let answer = answer(n, until);
                answered.borrow_mut().push(Instant::now());
                answer
            },
        };
        let done = ibus.commit(text, &desk, until);
        (done, answered.into_inner())
    }
}

fn type_into(ibus: &mut IBus, daemon: &Shared, text: &str) -> Result<Option<String>, Failure> {
    Shell::new(daemon, Duration::ZERO).commit(ibus, text)
}

#[test]
fn text_is_committed_whole_to_what_has_the_focus() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    assert_eq!(type_into(&mut ibus, &daemon, SHRUG), Ok(None));
    daemon.lock().unwrap().answer = 4;
    assert_eq!(type_into(&mut ibus, &daemon, "日本語"), Ok(None));
    ibus.let_go().unwrap();
    assert!(!ibus.heard().held);
    assert_eq!(
        daemon.lock().unwrap().seen,
        ["take", SHRUG, "take", "日本語", "let go"]
    );
}

/// A busy Shell still has the letters typed before while it answers everything it is asked.
#[test]
fn text_stays_behind_the_keys_of_a_slow_shell() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    let shell = Shell::new(&daemon, Duration::from_millis(80));
    for letters in [["a", "b"], ["c", "d"]] {
        for letter in letters {
            shell.keys.send(Err(letter)).unwrap();
        }
        assert_eq!(shell.commit(&mut ibus, SHRUG), Ok(None));
        daemon.lock().unwrap().answer = 4;
    }
    let d = daemon.lock().unwrap();
    assert_eq!(d.seen, ["take", "a", "b", SHRUG, "take", "c", "d", SHRUG]);
    let marks = |m: &&(String, bool)| m.0.starts_with(MARK) && !m.1;
    assert_eq!(d.off.iter().filter(marks).count(), 2, "{:?}", d.off);
}

/// Only the time since the last key counts, and after 30 ms there is none left to wait.
#[test]
fn the_pause_counts_from_the_last_key() {
    let ms = Duration::from_millis;
    let left = [None, Some(0), Some(10), Some(30), Some(500)].map(|quiet| pause(quiet.map(ms)));
    assert_eq!(left, [0, 30, 20, 0, 0].map(ms));
}

/// The pause begins when the Shell has passed the keys on, and is not repeated for each piece.
#[test]
fn a_window_gets_time_for_the_key_before_a_text() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    let shell = Shell::new(&daemon, Duration::ZERO);
    let wait = Duration::from_millis(300);
    let busy = |n, _| {
        if n < 2 {
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    };
    let text = "a日".repeat(2500);
    let (done, answered) = shell.commit_behind(&mut ibus, &text, (wait, soon()), &busy);
    assert_eq!(done, Ok(None));
    {
        let d = daemon.lock().unwrap();
        assert_eq!(d.seen[1..].concat(), text);
        assert!(d.came[0] - answered[1] >= wait);
        assert!(d.came[2] - d.came[0] < wait, "each piece waited");
    }
    // Without a key before it nothing is asked ahead of the text.
    daemon.lock().unwrap().answer = 4;
    let at_once = (Duration::ZERO, soon());
    let (done, answered) = shell.commit_behind(&mut ibus, "é", at_once, &|_, _| Ok(()));
    assert_eq!(done, Ok(None));
    assert!(*daemon.lock().unwrap().came.last().unwrap() <= answered[0]);
}

/// Neither the pause nor a Shell that does not answer during it costs the text.
#[test]
fn the_pause_loses_no_text() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    let shell = Shell::new(&daemon, Duration::ZERO);
    let late = |n, until: Instant| {
        if n > 0 {
            return Ok(());
        }
        std::thread::sleep(until.saturating_duration_since(Instant::now()));
        Err(Failure::Late)
    };
    let wait = Duration::from_millis(400);
    let within = Instant::now() + wait;
    let (done, _) = shell.commit_behind(&mut ibus, SHRUG, (wait, within), &late);
    assert_eq!(done, Ok(None));
    assert_eq!(daemon.lock().unwrap().seen, ["take", SHRUG]);
}

/// An engine that tells nothing costs one wait, not one for each text, and loses none.
#[test]
fn an_engine_without_marks_is_waited_for_once() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    daemon.lock().unwrap().tells = false;
    assert_eq!(type_into(&mut ibus, &daemon, "é"), Ok(None));
    daemon.lock().unwrap().answer = 4;
    let start = Instant::now();
    assert_eq!(type_into(&mut ibus, &daemon, "è"), Ok(None));
    assert!(start.elapsed() < FOLLOW / 2);
    assert_eq!(daemon.lock().unwrap().seen, ["take", "é", "take", "è"]);
}

/// Nor one for each pause, after which the daemon names the focus anew.
#[test]
fn an_engine_without_marks_is_waited_for_no_more_after_pauses() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    daemon.lock().unwrap().tells = false;
    let mut took = [Duration::ZERO; 4];
    for took in &mut took {
        let start = Instant::now();
        assert_eq!(type_into(&mut ibus, &daemon, "é"), Ok(None));
        *took = start.elapsed();
        let start = Instant::now();
        ibus.let_go().unwrap();
        assert!(start.elapsed() < ANSWER / 2, "a text would wait for it");
        std::thread::sleep(HOLD);
    }
    assert!(took[0] >= FOLLOW && took[1] >= FOLLOW, "{took:?}");
    assert!(took[2] < FOLLOW / 2 && took[3] < FOLLOW / 2, "{took:?}");
    // One that tells after all is asked again.
    let conn = daemon.lock().unwrap().conn.clone().unwrap();
    zbus::block_on(press(&conn, &format!("{MARK}0")));
    ibus.round_trip(soon()).unwrap();
    assert!(ibus.heard().mute.is_none());
}

/// The daemon gives a mark to whoever has the name by then, and IBus's picker does not end it.
#[test]
fn a_mark_that_comes_late_leaves_the_window_alive() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    let shell = Shell::new(&daemon, FOLLOW + ANSWER * 3);
    assert_eq!(shell.commit(&mut ibus, "é"), Ok(None));
    ibus.let_go().unwrap();
    assert!(ibus.heard().held, "the engine may have it");
    // None comes from an engine that does not tell, which must not keep the name for good.
    ibus.freed = Instant::now().checked_sub(OWED);
    ibus.let_go().unwrap();
    assert!(!ibus.heard().held);
    std::thread::sleep(FOLLOW + ANSWER);
    {
        let d = daemon.lock().unwrap();
        assert_eq!(d.seen, ["take", "é", "let go"]);
        assert!(!d.open && !d.deaf, "the mark went to the next picker");
    }
    // One on its way from the engine is waited for, and no longer than it takes.
    let conn = daemon.lock().unwrap().conn.clone().unwrap();
    ibus.take(soon()).unwrap();
    ibus.heard().due = Some(2);
    ibus.let_go().unwrap();
    assert!(ibus.heard().held);
    zbus::block_on(press(&conn, &format!("{MARK}2")));
    ibus.round_trip(soon()).unwrap();
    ibus.let_go().unwrap();
    assert!(!ibus.heard().held);
    // The name is taken anew with its marks.
    assert_eq!(type_into(&mut ibus, &daemon, "è"), Ok(None));
    assert!(ibus.heard().unsaid == 0 && daemon.lock().unwrap().registered);
}

/// The worker on a desktop made of two fake daemons, the IBus one and the Shell's.
struct Worker {
    requests: mpsc::Sender<Request>,
    ibus: Shared,
    _dir: tempfile::TempDir,
}

impl Worker {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("0123-unix-wayland-0");
        address_file(&file, "ours", 41);
        let (address, _) = address_in(&file).unwrap();
        let (ibus, state) = daemon(Some(SHELL), 1);
        let (shell, _) = daemon(None, 1);
        let desktop = Desktop {
            session: shell.conn.clone(),
            ibus,
            shell: 0,
            file,
            address,
        };
        let (requests, rx) = mpsc::channel();
        std::thread::spawn(move || {
            serve(&rx, Some(desktop));
            drop(shell);
        });
        Self {
            requests,
            ibus: state,
            _dir: dir,
        }
    }

    /// Without marks, so that nothing but the daemon is waited for.
    fn commit(&self, text: &str) -> Result<(), String> {
        let (reply, answer) = mpsc::sync_channel(1);
        let request = Request {
            text: text.into(),
            marks: Vec::new(),
            pause: Duration::ZERO,
            until: Instant::now() + LIMIT,
            reply,
        };
        self.requests.send(request).unwrap();
        answer.recv().unwrap()
    }

    fn stuck(&self, stuck: bool) {
        self.ibus.lock().unwrap().stuck = stuck;
    }
}

/// A loaded machine is slow now and then, which must not cost the words typed meanwhile.
#[test]
fn a_slow_answer_loses_no_text() {
    let worker = Worker::new();
    assert_eq!(worker.commit("a"), Ok(()));
    worker.stuck(true);
    let ibus = worker.ibus.clone();
    std::thread::spawn(move || {
        std::thread::sleep(ANSWER * 8 / 5);
        ibus.lock().unwrap().stuck = false;
    });
    assert_eq!(worker.commit("é"), Ok(()));
    // One that takes longer than a text may costs that text, and not those after it.
    worker.stuck(true);
    assert!(worker.commit("lost").is_err());
    let ibus = worker.ibus.clone();
    std::thread::spawn(move || {
        std::thread::sleep(ANSWER / 2);
        ibus.lock().unwrap().stuck = false;
    });
    assert_eq!(worker.commit("è"), Ok(()));
    let seen = worker.ibus.lock().unwrap().seen.clone();
    let texts: Vec<_> = seen.iter().filter(|s| *s != "take").collect();
    assert_eq!(texts, ["a", "é", "è"]);
}

/// A daemon that hangs holds up one text for its time and the rest together for [`ANSWER`]; it is
/// still listened to, so that a mark it had is ended, and the name given back.
#[test]
fn a_daemon_that_hangs_is_listened_to() {
    let worker = Worker::new();
    worker.stuck(true);
    assert!(worker.commit("é").is_err());
    let start = Instant::now();
    for _ in 0..50 {
        assert!(worker.commit("è").is_err());
    }
    assert!(start.elapsed() < ANSWER * 2, "{:?}", start.elapsed());
    worker.stuck(false);
    let conn = worker.ibus.lock().unwrap().conn.clone().unwrap();
    zbus::block_on(press(&conn, &format!("{MARK}1")));
    std::thread::sleep(HOLD * 2);
    let d = worker.ibus.lock().unwrap();
    assert!(d.off.contains(&(format!("{MARK}1"), false)), "{:?}", d.off);
    assert_eq!(d.seen.last().unwrap(), "let go");
    assert!(!d.seen.iter().any(|s| s == "é" || s == "è"), "{:?}", d.seen);
}

/// Nor does it cost the next text its whole time if it hung behind one that was sent.
#[test]
fn a_daemon_that_hangs_behind_a_text_is_not_waited_for_twice() {
    let worker = Worker::new();
    worker.ibus.lock().unwrap().jams = true;
    assert_eq!(worker.commit("é"), Ok(()));
    let start = Instant::now();
    assert!(worker.commit("è").is_err());
    assert!(start.elapsed() < ANSWER * 2, "{:?}", start.elapsed());
}

/// What waits for an answer leaves nothing behind once it has it.
#[test]
fn an_alarm_ends_with_what_it_is_for() {
    struct Bell(mpsc::Sender<()>);
    impl std::task::Wake for Bell {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
        }
    }
    let bell = || {
        let (tx, rx) = mpsc::channel();
        (Waker::from(Arc::new(Bell(tx))), rx)
    };
    let (waker, rung) = bell();
    let alarm_on = alarm(Duration::from_millis(20), waker);
    assert_eq!(rung.recv_timeout(ANSWER), Ok(()));
    drop(alarm_on);
    let (waker, rung) = bell();
    drop(alarm(Duration::from_secs(60), waker));
    let gone = Err(mpsc::RecvTimeoutError::Disconnected);
    assert_eq!(rung.recv_timeout(ANSWER), gone, "its thread sleeps on");
}

/// With nowhere to put the text nothing is sent, so the caller may type what it can.
#[test]
fn text_nothing_takes_is_not_sent() {
    for (focus, answer) in [(None, 1), (Some(FAKE), 1), (Some(SHELL), 3)] {
        let (mut ibus, daemon) = daemon(focus, answer);
        let refused = type_into(&mut ibus, &daemon, "é");
        assert!(matches!(refused, Err(Failure::Refused(_))), "{focus:?}");
        assert_eq!(daemon.lock().unwrap().seen, ["take"], "{focus:?} {answer}");
    }
    let (mut ibus, other_picker) = daemon(Some(SHELL), 1);
    type_into(&mut ibus, &other_picker, "a").unwrap();
    other_picker.lock().unwrap().answer = 3;
    let refused = type_into(&mut ibus, &other_picker, "é");
    assert!(matches!(refused, Err(Failure::Refused(_))));
    assert_eq!(other_picker.lock().unwrap().seen, ["take", "a", "take"]);
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    daemon.lock().unwrap().leaves = Some(2);
    let refused = type_into(&mut ibus, &daemon, "é");
    assert!(matches!(refused, Err(Failure::Refused(_))));
    assert_eq!(daemon.lock().unwrap().seen, ["take"], "the focus left");
}

/// The focus may go with the text on its way: that is said, and the text not sent again.
#[test]
fn text_the_focus_left_behind_is_said() {
    for question in [3, 4] {
        let (mut ibus, daemon) = daemon(Some(SHELL), 1);
        daemon.lock().unwrap().leaves = Some(question);
        let doubt = type_into(&mut ibus, &daemon, "é").unwrap();
        assert!(
            doubt.is_some_and(|why| why.contains("the focus moved")),
            "{question}"
        );
        assert_eq!(daemon.lock().unwrap().seen, ["take", "é"]);
    }
}

/// A long text stays with the window it began in.
#[test]
fn no_piece_follows_the_focus_to_another_window() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    ibus.heard().mute = Some(soon());
    {
        let mut d = daemon.lock().unwrap();
        (d.leaves, d.returns) = (Some(5), true);
    }
    let doubt = type_into(&mut ibus, &daemon, &"a".repeat(PIECE + 1)).unwrap();
    assert!(doubt.is_some_and(|why| why.contains("the focus moved")));
    assert_eq!(daemon.lock().unwrap().seen.len(), 2);
}

/// The daemon makes whoever has the name part of the keyboard at a shortcut of the user's; a
/// picker that does not answer, or does not end it, leaves every window deaf.
#[test]
fn a_shortcut_of_the_users_leaves_the_keyboard_alive() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    type_into(&mut ibus, &daemon, "é").unwrap();
    let conn = daemon.lock().unwrap().conn.clone().unwrap();
    zbus::block_on(async {
        press(&conn, "unicode").await;
        tell(&conn, "ProcessKeyEvent", &(0x61u32, 30u32, 0u32)).await;
        tell(&conn, "CommitTextReceived", &(ibus_text("ü"),)).await;
    });
    let until = soon();
    while daemon.lock().unwrap().seen.len() < 3 && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    let d = daemon.lock().unwrap();
    assert_eq!(d.keys, [false]);
    assert_eq!(d.off.last(), Some(&("unicode".to_string(), true)));
    assert_eq!(d.seen, ["take", "é", "ü"]);
}

/// A daemon that hangs holds the keys, buttons, and scrolling behind the text up no longer than a
/// text may take, and gets nothing to commit late, when the caller has gone on without it.
#[test]
fn a_daemon_that_hangs_is_given_up() {
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let start = Instant::now();
    let to = connection::Builder::unix_stream(ours);
    let connected = run(start + ANSWER, IBus::connect(to));
    assert!(matches!(connected, Err(Failure::Late)));
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    daemon.lock().unwrap().stuck = true;
    assert_eq!(type_into(&mut ibus, &daemon, "é"), Err(Failure::Late));
    assert!(
        start.elapsed() < ANSWER * 2 + LIMIT,
        "{:?}",
        start.elapsed()
    );
    drop(ibus);
    daemon.lock().unwrap().stuck = false;
    std::thread::sleep(ANSWER);
    let seen = daemon.lock().unwrap().seen.clone();
    assert!(!seen.contains(&"é".to_string()), "{seen:?}");
}

/// Programs keep one commit until Mutter ends it, so a piece must not follow before that.
#[test]
fn no_piece_of_a_long_text_takes_the_place_of_another() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    let text = "a日".repeat(2500);
    let shell = Shell::new(&daemon, Duration::from_millis(20));
    assert_eq!(shell.commit(&mut ibus, &text), Ok(None));
    let d = daemon.lock().unwrap();
    assert_eq!(d.seen.len(), 4);
    assert_eq!((d.seen[1..].concat(), d.dropped), (text, 0));
}

#[test]
fn long_text_goes_in_pieces_and_loses_nothing() {
    let text = "a日".repeat(1700);
    assert!(pieces(&text).all(|p| !p.is_empty() && p.len() <= PIECE));
    assert_eq!(pieces(&text).collect::<String>(), text);
    assert_eq!(pieces("").count(), 0);
}

#[test]
fn keys_that_insert_no_character_stay_keys() {
    let (e, shrug, enter, tab) = (0xE9, 0x0101_F937, 0xFF0D, 0xFF09);
    let keysyms = [0x61, e, enter, tab, shrug, 0x0100_200D];
    let got: Vec<_> = runs(&keysyms).collect();
    assert_eq!(
        got,
        [
            (Some("aé".to_string()), &keysyms[..2]),
            (None, &keysyms[2..4]),
            (Some("\u{1F937}\u{200D}".to_string()), &keysyms[4..]),
        ]
    );
}

fn address_file(path: &Path, name: &str, pid: u32) {
    let text =
        format!("# comment\nIBUS_ADDRESS=unix:path=/run/{name},guid=ab\nIBUS_DAEMON_PID={pid}\n");
    std::fs::write(path, text).unwrap();
}

/// The daemon that holds the name on the session bus need not be the one the Shell is on: what
/// counts is the file, as long as a process of this desktop wrote it.
#[test]
fn the_address_is_that_of_a_daemon_of_this_desktop() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("0123-unix-wayland-1");
    address_file(&dir.path().join("0123-unix-wayland-0"), "other", 41);
    address_file(&file, "ours", 412);
    std::fs::write(dir.path().join("0123-unix-1"), "").unwrap();
    let of = |pids: &[u32]| address_of(dir.path(), &pids.iter().copied().collect());
    let address = "unix:path=/run/ours,guid=ab".to_string();
    assert_eq!(of(&[7, 411, 412]), Ok((file, address)));
    assert!(of(&[7, 4]).is_err(), "another desktop's daemon wrote last");
    assert!(of(&[41, 412]).is_err(), "two addresses");
    let fifo = std::ffi::CString::new(dir.path().join("0123-unix-2").to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let (tx, rx) = mpsc::channel();
    let path = dir.path().to_path_buf();
    std::thread::spawn(move || tx.send(address_of(&path, &HashSet::from([412])).is_ok()));
    assert_eq!(rx.recv_timeout(ANSWER), Ok(true), "waits for a writer");
}

/// Two Shells on one daemon: its focus may be in either desktop.
#[test]
fn another_shell_of_the_account_is_seen() {
    let proc = tempfile::tempdir().unwrap();
    let uid = unsafe { libc::getuid() };
    let process = |pid: u32, name: &str, uid: u32| {
        let dir = proc.path().join(pid.to_string());
        std::fs::create_dir(&dir).unwrap();
        let status = format!("Name:\t{name}\nPid:\t{pid}\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n");
        std::fs::write(dir.join("status"), status).unwrap();
    };
    process(10, "gnome-shell", uid);
    process(11, "gnome-shell", uid + 1);
    process(12, "gnome-shell-cal", uid);
    std::fs::create_dir(proc.path().join("sys")).unwrap();
    assert!(!another_shell(proc.path(), 10));
    process(13, "gnome-shell", uid);
    assert!(another_shell(proc.path(), 10));
}
