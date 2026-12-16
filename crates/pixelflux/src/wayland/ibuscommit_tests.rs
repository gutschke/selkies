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

/// The daemon's side: who has the focus, how it answers for the name, and what it was sent.
struct Daemon {
    focus: Option<&'static str>,
    answer: u32,
    /// The focus goes with the `n`-th question after the name.
    leaves: Option<u32>,
    seen: Vec<String>,
}

fn daemon(focus: Option<&'static str>, answer: u32) -> (IBus, Arc<Mutex<Daemon>>) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let state = Arc::new(Mutex::new(Daemon {
        focus,
        answer,
        leaves: None,
        seen: Vec::new(),
    }));
    let d = state.clone();
    std::thread::spawn(move || zbus::block_on(answer_calls(theirs, d)));
    let ibus = zbus::block_on(IBus::connect(connection::Builder::unix_stream(ours))).unwrap();
    (ibus, state)
}

async fn answer_calls(sock: UnixStream, state: Arc<Mutex<Daemon>>) -> Option<()> {
    let conn = connection::Builder::unix_stream(sock)
        .server(zbus::Guid::generate())
        .p2p()
        .build()
        .await
        .ok()?;
    let mut stream = MessageStream::from(&conn);
    let tell = async |member: &str, path: &str| {
        let path = zbus::ObjectPath::try_from(path).unwrap();
        let call = Message::method_call(PICKER_PATH, member)
            .interface(PANEL_IFACE)
            .build(&(path,))
            .unwrap();
        conn.send(&call).await.unwrap();
    };
    loop {
        let message = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
            .await?
            .ok()?;
        let header = message.header();
        let member = header.member()?.to_string();
        let reply = || Message::method_return(&header);
        let answer = match member.as_str() {
            "Hello" => reply().build(&":1.9"),
            "RequestName" => {
                let (focus, answer) = {
                    let mut d = state.lock().unwrap();
                    d.seen.push("take".into());
                    (d.focus, d.answer)
                };
                let answered = reply().build(&answer).unwrap();
                conn.send(&answered).await.ok()?;
                if let Some(path) = focus.filter(|_| answer == 1) {
                    tell("FocusIn", path).await;
                }
                continue;
            }
            "NameHasOwner" => {
                let left = {
                    let mut d = state.lock().unwrap();
                    d.leaves = d.leaves.and_then(|n| n.checked_sub(1));
                    d.leaves == Some(0)
                };
                if left {
                    tell("FocusOut", SHELL).await;
                }
                reply().build(&true)
            }
            "ReleaseName" => {
                state.lock().unwrap().seen.push("let go".into());
                reply().build(&1u32)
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
                state.lock().unwrap().seen.push(s.to_string());
                continue;
            }
            _ => continue,
        };
        conn.send(&answer.unwrap()).await.ok()?;
    }
}

fn type_into(ibus: &mut IBus, text: &str) -> Result<(), Failure> {
    zbus::block_on(async {
        ibus.take().await?;
        ibus.round_trip().await?;
        ibus.commit(text).await
    })
}

#[test]
fn text_is_committed_whole_to_what_has_the_focus() {
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    type_into(&mut ibus, SHRUG).unwrap();
    daemon.lock().unwrap().answer = 4;
    type_into(&mut ibus, "日本語").unwrap();
    zbus::block_on(ibus.let_go()).unwrap();
    assert!(!ibus.held);
    assert_eq!(
        daemon.lock().unwrap().seen,
        ["take", SHRUG, "take", "日本語", "let go"]
    );
}

/// With nowhere to put the text nothing is sent, so the caller may type what it can.
#[test]
fn text_nothing_takes_is_not_sent() {
    for (focus, answer) in [(None, 1), (Some(FAKE), 1), (Some(SHELL), 3)] {
        let (mut ibus, daemon) = daemon(focus, answer);
        let refused = type_into(&mut ibus, "é");
        assert!(matches!(refused, Err(Failure::Refused(_))), "{focus:?}");
        assert_eq!(daemon.lock().unwrap().seen, ["take"], "{focus:?} {answer}");
    }
    let (mut ibus, other_picker) = daemon(Some(SHELL), 1);
    type_into(&mut ibus, "a").unwrap();
    other_picker.lock().unwrap().answer = 3;
    assert!(matches!(
        type_into(&mut ibus, "é"),
        Err(Failure::Refused(_))
    ));
    assert_eq!(other_picker.lock().unwrap().seen, ["take", "a", "take"]);
    let (mut ibus, daemon) = daemon(Some(SHELL), 1);
    daemon.lock().unwrap().leaves = Some(2);
    let refused = type_into(&mut ibus, "é");
    assert!(matches!(refused, Err(Failure::Refused(_))));
    assert_eq!(daemon.lock().unwrap().seen, ["take"], "the focus left");
}

#[test]
fn long_text_goes_in_pieces_and_loses_nothing() {
    let text = "a日".repeat(700);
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
