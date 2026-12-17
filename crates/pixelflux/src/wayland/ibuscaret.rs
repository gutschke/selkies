/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The text caret of the desktop a directly driven Mutter runs, read off its IBus.
//!
//! The programs there are Mutter's clients, not this compositor's, so their text-input says
//! nothing here. GNOME Shell hands the caret of the focused field on to IBus, which tells the
//! panel, where candidates are drawn. The daemon copies a message it sends to whoever has a match
//! rule for it: this asks for that one call and no other, so it sees no key and no text, and takes
//! no name, which would keep IBus's own picker from its shortcut.
//!
//! The place is told as it changes only, so it is not known before the first change.

use std::time::{Duration, Instant};

use zbus::message::Type;
use zbus::{Message, MessageStream, connection};

use super::ibuscommit::{DBUS, DBUS_PATH, Failure, PANEL_IFACE, address_in, find, run};
use super::mutterclient::{MonitorState, placed, scale_at};
use super::text_input;
use crate::sink::TextCaret;

const RULE: &str = "type='method_call',interface='org.freedesktop.IBus.Panel',\
                    member='SetCursorLocation',path='/org/freedesktop/IBus/Panel'";
/// What connecting may take.
const CONNECT: Duration = Duration::from_secs(5);
/// How long a desktop without an IBus is left before it is asked again.
const REST: Duration = Duration::from_secs(3);
/// How often a silent daemon is checked to be the one the Shell is on.
const CHECK: Duration = Duration::from_secs(30);
/// How long the monitors' scales are taken to be as read.
const FRESH: Duration = Duration::from_secs(1);

/// Report the caret from now on, on a thread of its own.
pub(super) fn follow() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = std::thread::Builder::new()
            .name("pf-ibus-caret".into())
            .spawn(|| {
                let mut scales = Scales::default();
                loop {
                    listen(&mut |at| text_input::report(at.map(|at| scales.physical(at))));
                    text_input::report(None);
                    std::thread::sleep(REST);
                }
            });
    });
}

/// Hand each new place to `tell`, until the daemon is gone or the Shell moves to another.
fn listen(tell: &mut dyn FnMut(Option<[i32; 4]>)) {
    let opened = run(Instant::now() + CONNECT, async {
        let session = connection::Builder::session().build().await?;
        let (file, address) = find(&session).await.map_err(Failure::Refused)?;
        let conn = connection::Builder::address(address.as_str())
            .build()
            .await?;
        let stream = MessageStream::from(&conn);
        conn.call_method(Some(DBUS), DBUS_PATH, Some(DBUS), "AddMatch", &(RULE,))
            .await?;
        Ok::<_, Failure>((file, address, stream))
    });
    let Ok(Ok((file, address, mut stream))) = opened else {
        return;
    };
    hear(&mut stream, CHECK, tell, || {
        address_in(&file).is_some_and(|(now, _)| now == address)
    });
}

/// The same for the messages of `stream`, for as long as it lasts and, after each `check` without
/// one, `stays` holds. A place comes as often as it passes the daemon, and is told once.
fn hear(
    stream: &mut MessageStream,
    check: Duration,
    tell: &mut dyn FnMut(Option<[i32; 4]>),
    stays: impl Fn() -> bool,
) {
    let mut last = None;
    loop {
        match run(Instant::now() + check, next(stream)) {
            Ok(Some(Ok(message))) => {
                if let Some(at) = place(&message)
                    && last != Some(at)
                {
                    last = Some(at);
                    tell(at);
                }
            }
            Ok(None | Some(Err(_))) => return,
            Err(_) if stays() => {}
            Err(_) => return,
        }
    }
}

async fn next(stream: &mut MessageStream) -> Option<zbus::Result<Message>> {
    use zbus::export::futures_core::Stream;
    std::future::poll_fn(|cx| std::pin::Pin::new(&mut *stream).poll_next(cx)).await
}

/// The caret `message` tells of, None where no field has one; None for any other message.
fn place(message: &Message) -> Option<Option<[i32; 4]>> {
    let header = message.header();
    if message.message_type() != Type::MethodCall
        || header.interface().map(|i| i.as_str()) != Some(PANEL_IFACE)
        || header.member().map(|m| m.as_str()) != Some("SetCursorLocation")
    {
        return None;
    }
    let (x, y, w, h): (i32, i32, i32, i32) = message.body().deserialize().ok()?;
    // The Shell takes a caret back by naming none of a size.
    Some((h > 0).then_some([x, y, w.max(0), h]))
}

/// The monitors' scales, read again once they are not [`FRESH`].
#[derive(Default)]
struct Scales {
    monitors: Vec<MonitorState>,
    read: Option<Instant>,
}

impl Scales {
    fn physical(&mut self, at: [i32; 4]) -> TextCaret {
        if self.read.is_none_or(|read| read.elapsed() > FRESH) {
            if let Ok(monitors) = placed() {
                self.monitors = monitors;
            }
            self.read = Some(Instant::now());
        }
        physical(&self.monitors, at)
    }
}

/// The Shell's logical pixels as those of the union layout, where a monitor at logical `x` lies at
/// `x` times its scale (`mutterclient::layout_config`).
fn physical(monitors: &[MonitorState], [x, y, w, h]: [i32; 4]) -> TextCaret {
    let scale = scale_at(monitors, x, y);
    let px = |v: i32| (f64::from(v) * scale).round() as i32;
    TextCaret {
        x: px(x),
        y: px(y),
        width: px(w),
        height: px(h),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc;

    use super::*;

    fn monitor(x: i32, scale: f64) -> MonitorState {
        MonitorState {
            connector: format!("Meta-{x}"),
            mode_id: "m".into(),
            x,
            y: 0,
            scale,
            transform: 0,
            primary: x == 0,
            placed: true,
        }
    }

    #[test]
    fn a_place_is_scaled_by_its_own_monitor() {
        let caret = |x, y, width, height| TextCaret {
            x,
            y,
            width,
            height,
        };
        let one = [monitor(0, 1.0)];
        assert_eq!(physical(&one, [225, 87, 1, 17]), caret(225, 87, 1, 17));
        let two = [monitor(0, 1.0), monitor(1000, 2.0)];
        assert_eq!(physical(&two, [999, 10, 1, 17]), caret(999, 10, 1, 17));
        assert_eq!(physical(&two, [1010, 10, 1, 17]), caret(2020, 20, 2, 34));
        assert_eq!(physical(&[], [5, 6, 0, 7]), caret(5, 6, 0, 7));
    }

    /// Copies are told once, a caret without a height is none, other calls are nothing, and the
    /// end of the connection ends it.
    #[test]
    fn places_are_told_as_they_change() {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let guid = zbus::Guid::generate();
        let daemon = std::thread::spawn(move || {
            zbus::block_on(async {
                let conn = connection::Builder::unix_stream(theirs)
                    .server(guid)
                    .p2p()
                    .build()
                    .await
                    .unwrap();
                let say = async |iface: &str, member: &str, at: (i32, i32, i32, i32)| {
                    let call = Message::method_call("/org/freedesktop/IBus/Panel", member)
                        .interface(iface)
                        .build(&at)
                        .unwrap();
                    conn.send(&call).await.unwrap();
                };
                say(PANEL_IFACE, "SetCursorLocation", (225, 87, 1, 17)).await;
                say(PANEL_IFACE, "SetCursorLocation", (225, 87, 1, 17)).await;
                say(PANEL_IFACE, "SetCursorLocationRelative", (1, 1, 1, 1)).await;
                say("org.example.Other", "SetCursorLocation", (2, 2, 2, 2)).await;
                say(PANEL_IFACE, "SetCursorLocation", (470, 242, 0, 32)).await;
                say(PANEL_IFACE, "SetCursorLocation", (0, 0, 0, 0)).await;
                std::thread::sleep(Duration::from_millis(200));
            });
        });
        let conn = zbus::block_on(connection::Builder::unix_stream(ours).p2p().build()).unwrap();
        let mut stream = MessageStream::from(&conn);
        drop(conn);
        let (tx, rx) = mpsc::channel();
        let until = Instant::now() + Duration::from_secs(5);
        hear(
            &mut stream,
            Duration::from_millis(50),
            &mut |at| tx.send(at).unwrap(),
            || Instant::now() < until,
        );
        assert!(Instant::now() < until, "the end went unseen");
        daemon.join().unwrap();
        drop(tx);
        assert_eq!(
            rx.iter().collect::<Vec<_>>(),
            [Some([225, 87, 1, 17]), Some([470, 242, 0, 32]), None]
        );
    }
}
