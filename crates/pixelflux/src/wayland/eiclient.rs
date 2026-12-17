/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! libei (EIS) input injection for the portal host-capture rung.
//!
//! GNOME and KDE hand a RemoteDesktop session an EIS socket through
//! `ConnectToEIS`; this drives keyboard, pointer, and touch over that socket
//! instead of the portal's `Notify*` D-Bus methods. It is the lower-latency
//! channel — one socket write per event, no bus round trip — and the one the
//! backends develop, so it is preferred wherever the portal offers it. The
//! frontend makes the choice permanent: once `ConnectToEIS` succeeds the
//! `Notify*` methods are refused for the life of the session, so the injector
//! is taken only after its handshake binds a usable device, and a portal that
//! never answers `ConnectToEIS` keeps the `Notify*` path (`portal.rs`).
//!
//! All socket I/O runs on one thread: it completes the handshake, binds the
//! seat's capabilities, tracks the devices the server creates, and emits queued
//! events, waking from a pipe the moment an event is queued so injection does
//! not wait on a poll tick. Keyboard keys arrive as xkb keycodes under selkies'
//! managed keymap; the compositor's own keymap (delivered over EIS) is
//! read-only here, so a key's base keysym is resolved against it and the
//! modifiers its level needs are synthesized, with a raw-keycode fallback for a
//! keysym that keymap does not carry. On a directly driven Mutter that fallback is
//! closed to characters, since another layout's key types another character, and text
//! is typed here too, each character on the key that Mutter's active layout has for
//! it (`Worker::type_text`). Its pointer is kept off GNOME's hot corner too, unless it is taken
//! there ([`steps_off`]).

use std::collections::HashMap;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reis::PendingRequestResult;
use reis::ei;
use reis::event::{DeviceCapability, EiEvent, EiEventConverter};
use reis::handshake::ei_handshake_blocking;
use smithay::input::keyboard::xkb;

use crate::wayland::keymap::{KeymapPolicy, compile_keymap};
use crate::wayland::wlclient::wake_pipe;

/// evdev keycodes carry an 8-count offset from xkb keycodes.
const EVDEV_OFFSET: u32 = 8;

/// The worker's one-shot readiness report to `spawn`: ready once a device bound, else the reason
/// the session yielded no injector.
type Ready = Arc<(Mutex<Option<Result<(), String>>>, std::sync::Condvar)>;

/// One injection request, produced on selkies' input threads and drained on the EIS thread.
enum Cmd {
    /// A point in the compositor's logical space, and where the host knows it, the point as a
    /// fraction of the one output under it (`HostSession::pointer_motion_abs`).
    MotionAbsolute {
        x: f32,
        y: f32,
        output_fraction: Option<(f64, f64)>,
    },
    MotionRelative {
        dx: f32,
        dy: f32,
    },
    Button {
        button: u32,
        pressed: bool,
    },
    Scroll {
        dx: f32,
        dy: f32,
        finish: bool,
    },
    ScrollDiscrete {
        x: i32,
        y: i32,
    },
    /// A key by xkb keycode, with the base keysym selkies resolved for it (used to place the
    /// key in the compositor's own keymap), or `None` for a key without one.
    Key {
        xkb_keycode: u32,
        keysym: Option<u32>,
        pressed: bool,
    },
    /// Characters, by keysym, to type on the compositor's own layout; answered with how many of
    /// them that layout has no key for, which are left out, or, with `whole`, leave all out.
    Text {
        keysyms: Vec<u32>,
        whole: bool,
        dropped: std::sync::mpsc::Sender<usize>,
    },
    /// Evdev keycodes to press and release, one after the other.
    Tap {
        keys: Vec<u32>,
    },
    /// Answered once the compositor has taken in every request before it, with the keys its
    /// layout has for `keysyms`, or with none where it lacks one of them.
    Sync {
        keysyms: &'static [u32],
        done: std::sync::mpsc::Sender<Synced>,
    },
}

/// The answer to [`EiInjector::sync`].
#[derive(Debug)]
pub struct Synced {
    /// The keys, by evdev keycode.
    pub keys: Vec<u32>,
    /// How long the last key pressed, other than by [`EiInjector::tap`], had been sent by then.
    pub quiet: Option<Duration>,
}

/// A handle to a live EIS session: input methods push commands and wake the worker.
pub(crate) struct EiInjector {
    queue: Arc<Mutex<Vec<Cmd>>>,
    wake: OwnedFd,
    alive: Arc<AtomicBool>,
}

impl EiInjector {
    /// Bring up an injector over an EIS socket (from the portal's `ConnectToEIS`), returning it
    /// only once the handshake has bound a keyboard or a pointer. The worker thread owns the
    /// socket for the session's life. With `mutter`, the compositor is a directly driven Mutter: a
    /// key whose character its layout lacks is not pressed, where its raw keycode would type
    /// another character, and the pointer leaves an edge as [`steps_off`] says.
    pub(crate) fn spawn(fd: OwnedFd, mutter: bool) -> Result<Self, String> {
        let stream = std::os::unix::net::UnixStream::from(fd);
        let context = ei::Context::new(stream).map_err(|e| format!("EIS context: {e}"))?;
        let (wake_rd, wake_wr) = wake_pipe()?;
        let queue = Arc::new(Mutex::new(Vec::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let ready = Arc::new((
            Mutex::new(None::<Result<(), String>>),
            std::sync::Condvar::new(),
        ));

        let (q, a, r) = (queue.clone(), alive.clone(), ready.clone());
        std::thread::Builder::new()
            .name("pf-host-eis".into())
            .spawn(move || Worker::run(context, wake_rd, q, a, r, mutter))
            .map_err(|e| format!("spawn EIS thread: {e}"))?;

        let (lock, cvar) = &*ready;
        let mut slot = lock.lock().unwrap();
        while slot.is_none() {
            slot = cvar.wait(slot).unwrap();
        }
        slot.take().unwrap()?;
        Ok(Self {
            queue,
            wake: wake_wr,
            alive,
        })
    }

    pub(crate) fn alive(&self) -> bool {
        self.alive.load(Ordering::Relaxed)
    }

    fn push(&self, cmd: Cmd) {
        if !self.alive() {
            return;
        }
        self.queue.lock().unwrap().push(cmd);
        let _ = nix_write(self.wake.as_raw_fd());
    }

    /// Queue absolute motion to the logical point (`x`, `y`). `output_fraction`, the point as a
    /// fraction of the output under it, is placed in the region of the device the point goes to
    /// where that device has exactly one: the device's region follows the output's mode, where
    /// the logical point is built from the stream geometry the portal announced at Start.
    pub(crate) fn pointer_motion_abs(&self, x: f64, y: f64, output_fraction: Option<(f64, f64)>) {
        self.push(Cmd::MotionAbsolute {
            x: x as f32,
            y: y as f32,
            output_fraction,
        });
    }

    pub(crate) fn pointer_motion(&self, dx: f64, dy: f64) {
        self.push(Cmd::MotionRelative {
            dx: dx as f32,
            dy: dy as f32,
        });
    }

    pub(crate) fn pointer_button(&self, button: i32, pressed: bool) {
        self.push(Cmd::Button {
            button: button as u32,
            pressed,
        });
    }

    pub(crate) fn pointer_axis(&self, dx: f64, dy: f64, finish: bool) {
        self.push(Cmd::Scroll {
            dx: dx as f32,
            dy: dy as f32,
            finish,
        });
    }

    pub(crate) fn pointer_axis_discrete(&self, axis: u32, steps: i32) {
        // EIS scroll_discrete counts in 120ths of a wheel notch on each axis, like wl_pointer.
        let v = steps * 120;
        let (x, y) = if axis == 0 { (0, v) } else { (v, 0) };
        self.push(Cmd::ScrollDiscrete { x, y });
    }

    pub(crate) fn key(&self, xkb_keycode: u32, keysym: Option<u32>, pressed: bool) {
        self.push(Cmd::Key {
            xkb_keycode,
            keysym,
            pressed,
        });
    }

    /// Type characters, by keysym, behind the keys already queued; `dropped` hears how many had
    /// no key. With `whole`, nothing is typed where that is any.
    pub(crate) fn text(
        &self,
        keysyms: Vec<u32>,
        whole: bool,
        dropped: std::sync::mpsc::Sender<usize>,
    ) {
        self.push(Cmd::Text {
            keysyms,
            whole,
            dropped,
        });
    }

    /// Press and release the keys `keys`, by evdev keycode, behind everything queued.
    pub(crate) fn tap(&self, keys: Vec<u32>) {
        self.push(Cmd::Tap { keys });
    }

    /// Have `done` hear once the compositor has taken in everything queued before: the keys, by
    /// evdev keycode, its layout has for `keysyms`, or none where it lacks one of them, and how
    /// long before the last key was pressed.
    pub(crate) fn sync(&self, keysyms: &'static [u32], done: std::sync::mpsc::Sender<Synced>) {
        self.push(Cmd::Sync { keysyms, done });
    }
}

/// A wake byte on the pipe; a full pipe already carries the pending signal.
fn nix_write(fd: i32) -> std::io::Result<()> {
    let one = [1u8];
    let n = unsafe { libc::write(fd, one.as_ptr() as *const libc::c_void, 1) };
    if n < 0 {
        let e = std::io::Error::last_os_error();
        if e.kind() != ErrorKind::WouldBlock {
            return Err(e);
        }
    }
    Ok(())
}

/// One device the server created: its proto object and the emulation state we keep for it.
struct Device {
    device: ei::Device,
    resumed: bool,
    emulating: bool,
    sequence: u32,
    pointer: Option<ei::Pointer>,
    pointer_abs: Option<ei::PointerAbsolute>,
    button: Option<ei::Button>,
    scroll: Option<ei::Scroll>,
    keyboard: Option<ei::Keyboard>,
    keymap: Option<KeymapPolicy>,
    /// The same keymap whole, and the latched and locked modifiers and the group it is in.
    layout: Option<xkb::Keymap>,
    locks: Locks,
    /// The logical rectangles this device's absolute motion may land in; none means anywhere.
    regions: Vec<Rect>,
}

/// A logical rectangle (x, y, width, height) of the compositor's space, where EIS regions lie.
type Rect = (u32, u32, u32, u32);

/// Whether `r` holds the logical point (`x`, `y`), its far edges excluded. The edges are summed
/// in `f64`, which holds any `u32` sum exactly.
fn holds(r: &Rect, x: f32, y: f32) -> bool {
    let (x, y) = (f64::from(x), f64::from(y));
    let (left, top) = (f64::from(r.0), f64::from(r.1));
    x >= left && y >= top && x < left + f64::from(r.2) && y < top + f64::from(r.3)
}

/// The point at fraction (`fx`, `fy`) of region `r`, clamped inside it, or `None` for an empty
/// region.
fn place_in_region(r: &Rect, (fx, fy): (f64, f64)) -> Option<(f32, f32)> {
    let axis = |fraction: f64, offset: u32, length: u32| {
        let size = f64::from(length);
        (f64::from(offset) + (fraction * size).clamp(0.0, size - 1.0)) as f32
    };
    (r.2 > 0 && r.3 > 0).then(|| (axis(fx, r.0, r.2), axis(fy, r.1, r.3)))
}

/// The absolute device for a point, as an index into `devices` (whether each can take motion
/// now, and its regions): the first ready one whose region holds the point, else the first
/// ready one without regions, which takes a point anywhere, else the first ready one. Mutter
/// gives each screencast stream its own absolute device and drops motion outside a device's
/// regions, so a second monitor needs its own device picked.
fn abs_target<'a>(
    devices: impl IntoIterator<Item = (bool, &'a [Rect])>,
    x: f32,
    y: f32,
) -> Option<usize> {
    devices
        .into_iter()
        .enumerate()
        .filter(|(_, (ready, _))| *ready)
        .min_by_key(|(_, (_, regions))| {
            if regions.iter().any(|r| holds(r, x, y)) {
                0
            } else if regions.is_empty() {
                1
            } else {
                2
            }
        })
        .map(|(i, _)| i)
}

/// Whether the pointer has to take a step down, and one to the right, before it goes from `at` to
/// `to`, with `origin` the top left point of the monitor it is on; `at` is `None` if not known.
///
/// GNOME puts two barriers at its hot corner, down the left edge and along the top edge for the
/// height of the panel, and Mutter lets nothing pass one but a motion straight away from it. One
/// that goes sideways as well is cut short, and counts as a push on the corner with its whole
/// length, which opens the overview. A Mutter without a monitor of its own starts with the pointer
/// in that corner. From right to left the corner is at the right edge, which is one pixel beyond
/// the last the pointer can be on, so that only the barrier along the top is in its way there.
fn steps_off(at: Option<(f32, f32)>, origin: (f32, f32), to: (f32, f32)) -> (bool, bool) {
    let Some(at) = at else {
        return (true, true);
    };
    (
        at.1 <= origin.1 && to.1 > at.1 && to.0 != at.0,
        at.0 <= origin.0 && to.0 > at.0 && to.1 != at.1,
    )
}

/// What of the compositor's keyboard state outlasts a key press.
#[derive(Clone, Copy, Default)]
struct Locks {
    latched: u32,
    locked: u32,
    group: u32,
}

/// Keys that choose a level, which typing a character may let go for its length.
const LEVEL_KEYSYMS: [u32; 3] = [0xffe1, 0xffe2, 0xfe03];
/// Keys that make a chord of any other: Control, Meta, Alt, Super, and Hyper.
const CHORD_KEYSYMS: std::ops::RangeInclusive<u32> = 0xffe7..=0xffee;
const CONTROL_KEYSYMS: std::ops::RangeInclusive<u32> = 0xffe3..=0xffe4;

/// The character a keysym stands for, 0 for none.
pub(crate) fn character(keysym: u32) -> u32 {
    xkb::keysym_to_utf32(xkb::Keysym::new(keysym))
}

/// The xkb keycode and the modifier keycodes to hold with it that type `wanted` (a code point) in
/// `keymap` as `locks` leave it, or `None` where no key does. Every candidate is tried on the
/// keymap itself, so the active group, Caps Lock, and an unusual key type are all accounted for.
fn place_character(keymap: &xkb::Keymap, locks: Locks, wanted: u32) -> Option<(u32, Vec<u32>)> {
    let state = |held: &[u32]| {
        let mut state = xkb::State::new(keymap);
        state.update_mask(0, locks.latched, locks.locked, 0, 0, locks.group);
        for &kc in held {
            state.update_key(xkb::Keycode::new(kc), xkb::KeyDirection::Down);
        }
        state
    };
    let codes = || keymap.min_keycode().raw().max(EVDEV_OFFSET + 1)..=keymap.max_keycode().raw();
    let plain = state(&[]);
    let sym = |state: &xkb::State, kc: u32| state.key_get_one_sym(xkb::Keycode::new(kc)).raw();
    let modifier = |keysym: u32| codes().find(|kc| sym(&plain, *kc) == keysym);
    let shift = modifier(LEVEL_KEYSYMS[0]);
    let altgr = modifier(LEVEL_KEYSYMS[2]);
    let holds = [
        Some(vec![]),
        shift.map(|s| vec![s]),
        altgr.map(|a| vec![a]),
        shift.zip(altgr).map(|(s, a)| vec![s, a]),
    ];
    holds.into_iter().flatten().find_map(|held| {
        let state = state(&held);
        codes()
            .find(|kc| character(sym(&state, *kc)) == wanted)
            .map(|kc| (kc, held))
    })
}

struct Worker {
    /// The compositor is a directly driven Mutter ([`EiInjector::spawn`]).
    mutter: bool,
    /// Where the last absolute motion left the pointer, unless something moved it since.
    at: Option<(f32, f32)>,
    /// A character left out for want of a key was said.
    said: bool,
    context: ei::Context,
    converter: EiEventConverter,
    devices: Vec<Device>,
    last_serial: u32,
    /// Held modifier evdev keycodes and their press count, so a key that synthesized a modifier
    /// releases exactly what it added.
    mod_refs: HashMap<u32, u32>,
    /// Per xkb keycode, the evdev key and synthesized modifiers its press emitted, replayed on
    /// release so a mid-stream keymap read cannot desync it.
    pressed: HashMap<u32, (u32, Vec<u32>)>,
    /// When the last key was pressed, other than by [`EiInjector::tap`].
    typed: Option<Instant>,
}

impl Worker {
    fn run(
        context: ei::Context,
        wake_rd: OwnedFd,
        queue: Arc<Mutex<Vec<Cmd>>>,
        alive: Arc<AtomicBool>,
        ready: Ready,
        mutter: bool,
    ) {
        let resp = match ei_handshake_blocking(
            &context,
            "pixelflux",
            ei::handshake::ContextType::Sender,
        ) {
            Ok(resp) => resp,
            Err(e) => {
                Self::signal(&ready, Err(format!("EIS handshake: {e}")));
                alive.store(false, Ordering::Relaxed);
                return;
            }
        };
        let mut worker = Worker {
            mutter,
            at: None,
            said: false,
            last_serial: resp.serial,
            converter: EiEventConverter::new(&context, resp),
            context,
            devices: Vec::new(),
            mod_refs: HashMap::new(),
            pressed: HashMap::new(),
            typed: None,
        };
        let _ = worker.context.flush();

        // Give the server its round to advertise the seat and create devices before reporting
        // what bound, so the caller's rung decision sees the real capability set.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(1500);
        let mut reported = false;
        loop {
            if !reported && (worker.has(|d| d.resumed) || std::time::Instant::now() >= deadline) {
                let bound = worker.devices.iter().any(|d| {
                    d.keyboard.is_some() || d.pointer.is_some() || d.pointer_abs.is_some()
                });
                if !bound {
                    Self::signal(
                        &ready,
                        Err("EIS session bound no keyboard or pointer".into()),
                    );
                    alive.store(false, Ordering::Relaxed);
                    return;
                }
                Self::signal(&ready, Ok(()));
                reported = true;
            }
            let timeout = if reported { -1 } else { 100 };
            if !worker.poll(wake_rd.as_raw_fd(), timeout) {
                break;
            }
            if worker.pump_socket().is_err() {
                break;
            }
            if reported {
                worker.drain(&queue);
            }
        }
        alive.store(false, Ordering::Relaxed);
        if !reported {
            Self::signal(&ready, Err("EIS session closed before it was ready".into()));
        }
    }

    fn signal(ready: &Ready, result: Result<(), String>) {
        let (lock, cvar) = &**ready;
        *lock.lock().unwrap() = Some(result);
        cvar.notify_all();
    }

    fn has(&self, f: impl Fn(&Device) -> bool) -> bool {
        self.devices.iter().any(f)
    }

    /// Block until the socket or the wake pipe is readable (or `timeout` ms elapses, `-1` for no
    /// limit); `false` on a poll error that should end the session.
    fn poll(&self, wake_fd: i32, timeout: i32) -> bool {
        let mut fds = [
            libc::pollfd {
                fd: self.context.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let n = unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout) };
        if n < 0 {
            return std::io::Error::last_os_error().kind() == ErrorKind::Interrupted;
        }
        let broken = libc::POLLHUP | libc::POLLERR | libc::POLLNVAL;
        // The wake pipe's write end lives in the injector handle: its hang-up is the session
        // being torn down, and a broken socket ends the session too.
        if (fds[0].revents | fds[1].revents) & broken != 0 {
            return false;
        }
        if fds[1].revents & libc::POLLIN != 0 {
            let mut buf = [0u8; 64];
            while unsafe { libc::read(wake_fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) }
                == buf.len() as isize
            {}
        }
        true
    }

    /// Read and dispatch whatever the server sent; `Err` on a closed or broken socket.
    fn pump_socket(&mut self) -> Result<(), ()> {
        match self.context.read() {
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
            Err(_) => return Err(()),
        }
        while let Some(result) = self.context.pending_event() {
            match result {
                PendingRequestResult::Request(event) => {
                    if self.converter.handle_event(event).is_err() {
                        return Err(());
                    }
                }
                PendingRequestResult::ParseError(_) => return Err(()),
                PendingRequestResult::InvalidObject(_) => {}
            }
        }
        while let Some(event) = self.converter.next_event() {
            self.handle(event);
        }
        Ok(())
    }

    fn handle(&mut self, event: EiEvent) {
        match event {
            EiEvent::SeatAdded(evt) => {
                evt.seat.bind_capabilities(
                    DeviceCapability::Pointer
                        | DeviceCapability::PointerAbsolute
                        | DeviceCapability::Keyboard
                        | DeviceCapability::Button
                        | DeviceCapability::Scroll
                        | DeviceCapability::Touch,
                );
                let _ = self.context.flush();
            }
            EiEvent::DeviceAdded(evt) => {
                let device = evt.device;
                let text = device
                    .keymap()
                    .filter(|_| device.interface::<ei::Keyboard>().is_some())
                    .and_then(keymap_text);
                let keymap = text.as_deref().and_then(policy_from_text);
                let layout = text.as_deref().and_then(compile_keymap);
                self.devices.push(Device {
                    pointer: device.interface(),
                    pointer_abs: device.interface(),
                    button: device.interface(),
                    scroll: device.interface(),
                    keyboard: device.interface(),
                    keymap,
                    layout,
                    locks: Locks::default(),
                    regions: device
                        .regions()
                        .iter()
                        .map(|r| (r.x, r.y, r.width, r.height))
                        .collect(),
                    device: device.device().clone(),
                    resumed: false,
                    emulating: false,
                    sequence: 0,
                });
            }
            EiEvent::DeviceRemoved(evt) => {
                self.devices.retain(|d| d.device != *evt.device.device());
            }
            EiEvent::DevicePaused(evt) => {
                if let Some(d) = self.find_mut(&evt.device) {
                    d.resumed = false;
                    d.emulating = false;
                }
            }
            EiEvent::DeviceResumed(evt) => {
                self.last_serial = evt.serial;
                if let Some(d) = self.find_mut(&evt.device) {
                    d.resumed = true;
                    d.emulating = false;
                }
            }
            EiEvent::KeyboardModifiers(evt) => {
                self.last_serial = evt.serial;
                let locks = Locks {
                    latched: evt.latched,
                    locked: evt.locked,
                    group: evt.group,
                };
                if let Some(d) = self.find_mut(&evt.device) {
                    d.locks = locks;
                }
            }
            EiEvent::Disconnected(_) => {
                self.devices.clear();
            }
            _ => {}
        }
    }

    fn find_mut(&mut self, device: &reis::event::Device) -> Option<&mut Device> {
        self.devices
            .iter_mut()
            .find(|d| d.device == *device.device())
    }

    fn drain(&mut self, queue: &Arc<Mutex<Vec<Cmd>>>) {
        let cmds = std::mem::take(&mut *queue.lock().unwrap());
        for cmd in cmds {
            self.emit(cmd);
        }
        let _ = self.context.flush();
    }

    fn emit(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::MotionAbsolute {
                x,
                y,
                output_fraction,
            } => {
                let devices = self
                    .devices
                    .iter()
                    .map(|d| (d.resumed && d.pointer_abs.is_some(), d.regions.as_slice()));
                if let Some(i) = abs_target(devices, x, y) {
                    let (x, y) = match (output_fraction, self.devices[i].regions.as_slice()) {
                        (Some(fraction), [region]) => {
                            place_in_region(region, fraction).unwrap_or((x, y))
                        }
                        _ => (x, y),
                    };
                    if self.mutter {
                        self.step_off(x, y);
                    }
                    let regions = &self.devices[i].regions;
                    let taken = regions.is_empty() || regions.iter().any(|r| holds(r, x, y));
                    self.at = taken.then_some((x, y));
                    self.start(i);
                    self.devices[i]
                        .pointer_abs
                        .as_ref()
                        .unwrap()
                        .motion_absolute(x, y);
                    self.frame(i);
                }
            }
            Cmd::MotionRelative { dx, dy } => {
                self.at = None;
                self.move_by(dx, dy);
            }
            Cmd::Button { button, pressed } => {
                if let Some(i) = self.ready_index(|d| d.button.is_some()) {
                    self.start(i);
                    self.devices[i]
                        .button
                        .as_ref()
                        .unwrap()
                        .button(button, button_state(pressed));
                    self.frame(i);
                }
            }
            Cmd::Scroll { dx, dy, finish } => {
                if let Some(i) = self.ready_index(|d| d.scroll.is_some()) {
                    self.start(i);
                    let scroll = self.devices[i].scroll.as_ref().unwrap();
                    if dx != 0.0 || dy != 0.0 {
                        scroll.scroll(dx, dy);
                    }
                    if finish {
                        scroll.scroll_stop(1, 1, 0);
                    }
                    self.frame(i);
                }
            }
            Cmd::ScrollDiscrete { x, y } => {
                if let Some(i) = self.ready_index(|d| d.scroll.is_some()) {
                    self.start(i);
                    self.devices[i]
                        .scroll
                        .as_ref()
                        .unwrap()
                        .scroll_discrete(x, y);
                    self.frame(i);
                }
            }
            Cmd::Key {
                xkb_keycode,
                keysym,
                pressed,
            } => self.emit_key(xkb_keycode, keysym, pressed),
            Cmd::Text {
                keysyms,
                whole,
                dropped,
            } => {
                let lacking = if whole { self.lacking(&keysyms) } else { 0 };
                let left_out = if lacking == 0 {
                    self.type_text(&keysyms)
                } else {
                    lacking
                };
                let _ = dropped.send(left_out);
            }
            Cmd::Tap { keys } => {
                if let Some(i) = self.ready_index(|d| d.keyboard.is_some()) {
                    self.start(i);
                    for evdev in keys {
                        self.tap(i, evdev, true);
                        self.tap(i, evdev, false);
                    }
                }
            }
            Cmd::Sync { keysyms, done } => {
                let synced = Synced {
                    keys: self.keys_of(keysyms),
                    quiet: self.typed.map(|at| at.elapsed()),
                };
                let callback = self.converter.connection().connection().sync(1);
                self.converter.add_callback_handler(callback, move |_| {
                    let _ = done.send(synced);
                });
                let _ = self.context.flush();
            }
        }
    }

    fn move_by(&mut self, dx: f32, dy: f32) {
        if let Some(i) = self.ready_index(|d| d.pointer.is_some()) {
            self.start(i);
            self.devices[i]
                .pointer
                .as_ref()
                .unwrap()
                .motion_relative(dx, dy);
            self.frame(i);
        }
    }

    /// Take the pointer clear of the hot corner's barriers on its way to (`x`, `y`). With a button
    /// held too: a drag from an edge would be cut short as any other motion is.
    fn step_off(&mut self, x: f32, y: f32) {
        let origin = self.at.and_then(|(x, y)| {
            let mut regions = self.devices.iter().flat_map(|d| &d.regions);
            regions.find(|r| holds(r, x, y))
        });
        let origin = origin.map_or((0.0, 0.0), |r| (r.0 as f32, r.1 as f32));
        let (down, right) = steps_off(self.at, origin, (x, y));
        // Any length clears them, and the pointer is past the first before it takes the second.
        if down {
            self.move_by(0.0, 1.0);
        }
        if right {
            self.move_by(1.0, 0.0);
        }
    }

    /// The evdev keycodes whose plain press gives `keysyms`, or none where one has no such key.
    fn keys_of(&self, keysyms: &[u32]) -> Vec<u32> {
        let Some(layout) = self
            .ready_index(|d| d.keyboard.is_some() && d.layout.is_some())
            .and_then(|i| self.devices[i].layout.as_ref())
        else {
            return Vec::new();
        };
        let plain = xkb::State::new(layout);
        let key = |keysym: &u32| {
            (layout.min_keycode().raw()..=layout.max_keycode().raw())
                .find(|kc| plain.key_get_one_sym(xkb::Keycode::new(*kc)).raw() == *keysym)
                .map(|kc| kc.saturating_sub(EVDEV_OFFSET))
        };
        keysyms
            .iter()
            .map(key)
            .collect::<Option<_>>()
            .unwrap_or_default()
    }

    /// How many of the characters the compositor's active layout has no key for.
    fn lacking(&self, keysyms: &[u32]) -> usize {
        let device = self
            .ready_index(|d| d.keyboard.is_some() && d.layout.is_some())
            .map(|i| &self.devices[i]);
        let Some((layout, locks)) = device.and_then(|d| Some((d.layout.as_ref()?, d.locks))) else {
            return keysyms.len();
        };
        let typed = |wanted| wanted != 0 && place_character(layout, locks, wanted).is_some();
        keysyms.iter().filter(|k| !typed(character(**k))).count()
    }

    /// Type each character on the key the compositor's active layout has for it, holding what its
    /// level needs, and leave out those it has none for; how many were left out. Shift and AltGr
    /// held meanwhile are let go for its length. Under Control, Alt, or Super nothing is typed,
    /// since the keys would be a shortcut.
    fn type_text(&mut self, keysyms: &[u32]) -> usize {
        let Some(i) = self.ready_index(|d| d.keyboard.is_some() && d.layout.is_some()) else {
            return keysyms.len();
        };
        let layout = self.devices[i].layout.clone().unwrap();
        let mut locks = self.devices[i].locks;
        let names = |evdev: u32, any: &dyn Fn(u32) -> bool| {
            let kc = xkb::Keycode::new(evdev + EVDEV_OFFSET);
            layout
                .key_get_syms_by_level(kc, locks.group, 0)
                .iter()
                .any(|s| any(s.raw()))
        };
        let chord = |s: u32| CHORD_KEYSYMS.contains(&s) || CONTROL_KEYSYMS.contains(&s);
        if self
            .pressed
            .values()
            .any(|(evdev, _)| names(*evdev, &chord))
        {
            return keysyms.len();
        }
        let level = |s: u32| LEVEL_KEYSYMS.contains(&s);
        let (lifted, others): (Vec<_>, Vec<_>) = self
            .pressed
            .iter()
            .map(|(kc, (evdev, _))| (*kc, *evdev))
            .partition(|(_, evdev)| names(*evdev, &level));
        // A key still down could not be pressed again for a character it carries.
        for (xkb_keycode, _) in others {
            self.emit_key(xkb_keycode, None, false);
        }
        self.start(i);
        for (_, evdev) in &lifted {
            self.tap(i, *evdev, false);
        }
        let mut dropped = 0;
        for &keysym in keysyms {
            let wanted = character(keysym);
            let Some((kc, held)) = (wanted != 0)
                .then(|| place_character(&layout, locks, wanted))
                .flatten()
            else {
                dropped += 1;
                continue;
            };
            let keys: Vec<u32> = held
                .into_iter()
                .chain([kc])
                .map(|kc| kc - EVDEV_OFFSET)
                .collect();
            for evdev in &keys {
                self.tap(i, *evdev, true);
            }
            for evdev in keys.iter().rev() {
                self.tap(i, *evdev, false);
            }
            locks.latched = 0;
            self.typed = Some(Instant::now());
        }
        for (_, evdev) in &lifted {
            self.tap(i, *evdev, true);
        }
        dropped
    }

    /// One key event in a frame of its own.
    fn tap(&mut self, index: usize, evdev: u32, pressed: bool) {
        if let Some(kbd) = &self.devices[index].keyboard {
            kbd.key(evdev, key_state(pressed));
        }
        self.frame(index);
    }

    /// Whether pressing the raw key of `keysym` would type another character: it stands for one,
    /// and the compositor's active layout has it nowhere.
    fn types_another(&self, index: usize, keysym: u32) -> bool {
        let device = &self.devices[index];
        let wanted = character(keysym);
        wanted >= 0x20
            && device
                .keymap
                .as_ref()
                .is_some_and(|policy| policy.resolve(keysym).is_none())
            && device
                .layout
                .as_ref()
                .is_some_and(|layout| place_character(layout, device.locks, wanted).is_none())
    }

    fn emit_key(&mut self, xkb_keycode: u32, keysym: Option<u32>, pressed: bool) {
        let Some(i) = self.ready_index(|d| d.keyboard.is_some()) else {
            return;
        };
        if self.mutter && pressed && keysym.is_some_and(|sym| self.types_another(i, sym)) {
            if !self.said {
                self.said = true;
                eprintln!(
                    "[HostCapture] a key was left out: the desktop's layout lacks its character (said once)."
                );
            }
            return;
        }
        self.start(i);
        if pressed {
            let (evdev, mods) = self.resolve_key(i, xkb_keycode, keysym);
            let kbd = self.devices[i].keyboard.as_ref().unwrap();
            for &m in &mods {
                if *self.mod_refs.entry(m).or_insert(0) == 0 {
                    kbd.key(m, key_state(true));
                }
                *self.mod_refs.get_mut(&m).unwrap() += 1;
            }
            kbd.key(evdev, key_state(true));
            self.pressed.insert(xkb_keycode, (evdev, mods));
            self.typed = Some(Instant::now());
        } else if let Some((evdev, mods)) = self.pressed.remove(&xkb_keycode) {
            let kbd = self.devices[i].keyboard.as_ref().unwrap();
            kbd.key(evdev, key_state(false));
            for m in mods.into_iter().rev() {
                let count = self
                    .mod_refs
                    .get(&m)
                    .copied()
                    .unwrap_or(0)
                    .saturating_sub(1);
                if count == 0 {
                    self.mod_refs.remove(&m);
                    kbd.key(m, key_state(false));
                } else {
                    self.mod_refs.insert(m, count);
                }
            }
        }
        self.frame(i);
    }

    /// The evdev keycode and modifier evdev keycodes to press this key with: its base keysym
    /// placed in the compositor's own keymap where that keymap carries it, else the raw keycode.
    fn resolve_key(&self, index: usize, xkb_keycode: u32, keysym: Option<u32>) -> (u32, Vec<u32>) {
        let raw = xkb_keycode.saturating_sub(EVDEV_OFFSET);
        let (Some(sym), Some(policy)) = (keysym, self.devices[index].keymap.as_ref()) else {
            return (raw, Vec::new());
        };
        match policy.resolve(sym) {
            Some((kc, level)) => {
                let mut mods = Vec::new();
                if level & 1 != 0 {
                    mods.push(policy_shift(policy));
                }
                if level & 2 != 0 {
                    mods.push(policy_altgr(policy));
                }
                (
                    kc.saturating_sub(EVDEV_OFFSET),
                    mods.into_iter().flatten().collect(),
                )
            }
            None => (raw, Vec::new()),
        }
    }

    /// The lowest-indexed resumed device matching `want`.
    fn ready_index(&self, want: impl Fn(&Device) -> bool) -> Option<usize> {
        self.devices.iter().position(|d| d.resumed && want(d))
    }

    fn start(&mut self, index: usize) {
        let d = &mut self.devices[index];
        if !d.emulating {
            d.device.start_emulating(self.last_serial, d.sequence);
            d.sequence = d.sequence.wrapping_add(1);
            d.emulating = true;
        }
    }

    fn frame(&mut self, index: usize) {
        self.devices[index]
            .device
            .frame(self.last_serial, now_micros());
    }
}

/// The Shift keycode of a keymap, as an evdev code, if it carries one.
fn policy_shift(policy: &KeymapPolicy) -> Option<u32> {
    policy
        .resolve(0xffe1)
        .map(|(kc, _)| kc.saturating_sub(EVDEV_OFFSET))
}

/// The ISO_Level3_Shift (AltGr) keycode of a keymap, as an evdev code, if it carries one.
fn policy_altgr(policy: &KeymapPolicy) -> Option<u32> {
    policy
        .resolve(0xfe03)
        .map(|(kc, _)| kc.saturating_sub(EVDEV_OFFSET))
}

/// The compositor's keymap as text. The mmap is read once; a keymap that does not compile leaves
/// keys to the raw-keycode path.
fn keymap_text(keymap: &reis::event::Keymap) -> Option<String> {
    let map = unsafe {
        memmap2::MmapOptions::new()
            .len(keymap.size as usize)
            .map(keymap.fd.as_raw_fd())
            .ok()?
    };
    let text = std::ffi::CStr::from_bytes_until_nul(&map)
        .ok()?
        .to_str()
        .ok()?;
    Some(text.to_string())
}

/// A base-layout resolver over keymap text, or `None` when it does not compile.
fn policy_from_text(text: &str) -> Option<KeymapPolicy> {
    compile_keymap(text)?;
    let mut policy = KeymapPolicy::empty();
    policy.rebuild_base(text.to_string()).then_some(policy)
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

fn button_state(pressed: bool) -> ei::button::ButtonState {
    if pressed {
        ei::button::ButtonState::Press
    } else {
        ei::button::ButtonState::Released
    }
}

fn key_state(pressed: bool) -> ei::keyboard::KeyState {
    if pressed {
        ei::keyboard::KeyState::Press
    } else {
        ei::keyboard::KeyState::Released
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wayland::keymap::compile_rmlvo;
    use crate::wayland::wlclient::memfd_with;
    use reis::eis;
    use reis::handshake::EisHandshaker;
    use reis::request::{EisRequest, EisRequestConverter};
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;
    use std::thread::JoinHandle;
    use std::time::Duration;

    /// Mutter gives each screencast stream its own absolute device, and drops motion
    /// outside a device's regions: a point goes to the device whose region holds it.
    #[test]
    fn absolute_motion_goes_to_the_device_whose_region_holds_it() {
        let top: &[Rect] = &[(0, 0, 2544, 1318)];
        let bottom: &[Rect] = &[(0, 1318, 2556, 1302)];
        let devices = [(true, top), (true, bottom), (false, bottom)];
        assert_eq!(abs_target(devices, 100.0, 1400.0), Some(1));
        assert_eq!(abs_target(devices, 100.0, 100.0), Some(0));
        assert_eq!(abs_target(devices, 9000.0, 9000.0), Some(0));
        assert_eq!(abs_target([(true, &[][..])], 5.0, 5.0), Some(0));
        assert_eq!(abs_target([(false, &[][..])], 5.0, 5.0), None);
    }

    /// A device without regions takes a point anywhere, so a point no region holds goes to it
    /// rather than to a device that would drop it; a device whose region holds the point still
    /// comes first.
    #[test]
    fn a_device_without_regions_takes_a_point_no_region_holds() {
        let left: &[Rect] = &[(0, 0, 100, 100)];
        let anywhere: &[Rect] = &[];
        assert_eq!(
            abs_target([(true, left), (true, anywhere)], 500.0, 500.0),
            Some(1)
        );
        assert_eq!(
            abs_target([(true, anywhere), (true, left)], 50.0, 50.0),
            Some(1)
        );
    }

    /// A region reaching past `u32::MAX` holds its points instead of overflowing its edge.
    #[test]
    fn a_region_at_the_end_of_the_space_holds_its_points() {
        let far = (u32::MAX - 10, u32::MAX - 10, 100, 100);
        assert!(holds(&far, u32::MAX as f32, u32::MAX as f32));
        assert!(!holds(&far, 0.0, 0.0));
    }

    /// A base keysym present in the compositor keymap resolves to that keymap's keycode with the
    /// modifiers its level needs; a Shift-level glyph carries the keymap's own Shift keycode, and
    /// a keysym the keymap lacks leaves the raw keycode untouched.
    #[test]
    fn keyboard_resolves_against_the_host_keymap() {
        let text = compile_rmlvo("", "", "us", "", "").expect("us keymap");
        let policy = policy_from_text(&text).expect("policy");
        // 'a' sits at level 0 on AD01's neighbor; take it from the keymap itself.
        let (a_kc, a_level) = policy.resolve(0x61).expect("a resolves");
        assert_eq!(a_level, 0, "lowercase is unshifted");
        // 'A' is the same key one level up, so it needs Shift.
        let (upper_kc, upper_level) = policy.resolve(0x41).expect("A resolves");
        assert_eq!(upper_kc, a_kc, "same physical key");
        assert_eq!(upper_level & 1, 1, "uppercase needs Shift");
        // The keymap carries a Shift keycode, returned as an evdev code (xkb - 8).
        let shift = policy_shift(&policy).expect("shift keycode");
        assert!(shift >= 1, "a real evdev keycode");
        // A keysym US cannot type has no base hit.
        assert_eq!(
            policy.resolve(0x0439),
            None,
            "Cyrillic short-i absent from us"
        );
    }

    /// The keymap of `layout` (`us`, `us(altgr-intl)`, `us,ru`), ending in a NUL as sent.
    fn layout_text(layout: &str) -> Option<String> {
        let (name, variant) = layout
            .strip_suffix(')')
            .and_then(|l| l.split_once('('))
            .unwrap_or((layout, ""));
        compile_rmlvo("", "", name, variant, "").map(|text| text + "\0")
    }

    /// A character is placed by what the keymap types in the state it is in: on a level of its
    /// own, under Caps Lock, in the active group, or nowhere.
    #[test]
    fn a_character_is_placed_where_the_active_layout_types_it() {
        let keymap = |layout: &str| {
            let text = layout_text(layout).expect("keymap");
            compile_keymap(text.trim_end_matches('\0')).expect("compiles")
        };
        let (us, intl, both) = (keymap("us"), keymap("us(altgr-intl)"), keymap("us,ru"));
        let none = Locks::default();
        let caps = Locks {
            locked: 1 << us.mod_get_index(xkb::MOD_NAME_CAPS),
            ..none
        };
        let second = Locks { group: 1, ..none };
        let e_acute = u32::from('\u{e9}');
        let (e, shift) = (26, 50);
        assert_eq!(place_character(&us, none, e_acute), None);
        assert_eq!(place_character(&us, none, 'e' as u32), Some((e, vec![])));
        assert_eq!(
            place_character(&us, none, 'E' as u32),
            Some((e, vec![shift]))
        );
        assert_eq!(
            place_character(&us, caps, 'e' as u32),
            Some((e, vec![shift])),
            "Caps Lock turns the key around"
        );
        let (kc, held) = place_character(&intl, none, e_acute).expect("AltGr and e");
        assert_eq!((kc, held.len()), (e, 1));
        assert_ne!(held[0], shift);
        assert_eq!(
            place_character(&intl, none, u32::from('\u{c9}')).map(|(kc, held)| (kc, held.len())),
            Some((e, 2))
        );
        let ef = u32::from('\u{444}');
        assert_eq!(place_character(&both, none, ef), None);
        assert_eq!(place_character(&both, second, ef), Some((38, vec![])));
        assert_eq!(
            place_character(&both, second, 'a' as u32),
            None,
            "the other group's keys type something else now"
        );
    }

    /// The key events an injector sends a server whose keyboard has `layout`.
    fn keys_sent(
        layout: &'static str,
        mutter: bool,
        inject: impl FnOnce(&EiInjector),
    ) -> Vec<String> {
        let (server_sock, client_sock) = UnixStream::pair().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let server = eis_server(server_sock, vec![vec![]], Some(layout), seen.clone());
        let injector =
            EiInjector::spawn(OwnedFd::from(client_sock), mutter).expect("injector binds a device");
        inject(&injector);
        std::thread::sleep(Duration::from_millis(300));
        drop(injector);
        server.join().unwrap();
        let seen = seen.lock().unwrap();
        seen.iter()
            .filter_map(|l| l.strip_prefix("key "))
            .map(str::to_string)
            .collect()
    }

    /// Text goes on the layout's keys and a character it lacks on none, with a held Shift let go
    /// meanwhile; under a held Control it would be a shortcut, so none of it is typed.
    #[test]
    fn text_is_typed_on_the_layouts_keys_or_left_out() {
        let text = |injector: &EiInjector, text: &str| {
            let (tx, rx) = std::sync::mpsc::channel();
            injector.text(
                text.chars()
                    .map(crate::wayland::keymap::keysym_for_char)
                    .collect(),
                false,
                tx,
            );
            rx.recv_timeout(Duration::from_secs(2)).expect("answered")
        };
        let got = keys_sent("us", true, |injector| {
            injector.key(50, Some(0xffe1), true);
            injector.key(24, Some(0x71), true);
            assert_eq!(text(injector, "a\u{e9}\u{6f22}B"), 2);
            injector.key(24, Some(0x71), false);
            injector.key(50, Some(0xffe1), false);
        });
        assert_eq!(
            got,
            [
                "42 true", "16 true", "16 false", "42 false", "30 true", "30 false", "42 true",
                "48 true", "48 false", "42 false", "42 true", "42 false"
            ]
        );
        let got = keys_sent("us", true, |injector| {
            injector.key(37, Some(0xffe3), true);
            assert_eq!(text(injector, "ab"), 2);
        });
        assert_eq!(got, ["29 true"]);
    }

    /// Where another layout's key would type another character, it is not pressed; a compositor
    /// the raw keycode is meant for still gets it.
    #[test]
    fn a_key_whose_character_the_layout_lacks_is_pressed_only_where_that_is_wanted() {
        let press = |injector: &EiInjector| {
            injector.key(11, Some(0xe9), true);
            injector.key(11, Some(0xe9), false);
            injector.key(36, Some(0xff0d), true);
            injector.key(36, Some(0xff0d), false);
        };
        assert_eq!(keys_sent("us", true, press), ["28 true", "28 false"]);
        assert_eq!(
            keys_sent("us", false, press),
            ["3 true", "3 false", "28 true", "28 false"]
        );
    }

    /// Text wanted whole is typed whole or not at all, and a sync is answered behind it.
    #[test]
    fn text_wanted_whole_is_not_typed_in_part() {
        let got = keys_sent("us", true, |injector| {
            for (text, lacking) in [("a\u{e9}b", 1), ("c", 0)] {
                let (tx, rx) = std::sync::mpsc::channel();
                let keysyms = text.chars().map(crate::wayland::keymap::keysym_for_char);
                injector.text(keysyms.collect(), true, tx);
                assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok(lacking));
            }
            for (keysyms, keys) in [
                (&[0x1008ff36, 0x62][..], vec![221, 48]),
                (&[0x62, 0xe9], vec![]),
            ] {
                let (tx, rx) = std::sync::mpsc::channel();
                injector.sync(keysyms, tx);
                let synced = rx.recv_timeout(Duration::from_secs(2)).unwrap();
                assert_eq!(synced.keys, keys);
            }
            injector.tap(vec![221, 48]);
        });
        assert_eq!(
            got,
            [
                "46 true",
                "46 false",
                "221 true",
                "221 false",
                "48 true",
                "48 false"
            ]
        );
    }

    /// A sync tells how long the last key typed was before it, whichever way that was sent, and
    /// counts neither a release, nor a text the layout does not have, nor a mark.
    #[test]
    fn a_sync_tells_how_long_no_key_was_typed() {
        let pause = Duration::from_millis(60);
        keys_sent("us", true, |injector| {
            let quiet = || {
                let (tx, rx) = std::sync::mpsc::channel();
                injector.sync(&[], tx);
                rx.recv_timeout(Duration::from_secs(2)).unwrap().quiet
            };
            let text = |keysyms: &[u32], whole| {
                let (tx, _rx) = std::sync::mpsc::channel();
                injector.text(keysyms.to_vec(), whole, tx);
            };
            assert_eq!(quiet(), None);
            injector.key(24, Some(0x71), true);
            assert!(quiet().unwrap() < pause);
            std::thread::sleep(pause);
            injector.key(24, Some(0x71), false);
            text(&[0x62, 0xe9], true);
            injector.tap(vec![221]);
            assert!(quiet().unwrap() >= pause);
            text(&[0x62], true);
            assert!(quiet().unwrap() < pause);
        });
    }

    /// A minimal in-process EIS server on `sock`: it completes the handshake, offers one seat,
    /// and on the client's bind adds one resumed device per entry of `regions`, with those
    /// regions, in one flush. Every request it then receives is recorded in `seen`, motion
    /// naming the device (by its entry) it arrived on.
    fn eis_server(
        sock: UnixStream,
        regions: Vec<Vec<Rect>>,
        layout: Option<&'static str>,
        seen: Arc<Mutex<Vec<String>>>,
    ) -> JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = eis::Context::new(sock).unwrap();
            let mut handshaker = EisHandshaker::new(&ctx, 1);
            let resp = 'hs: loop {
                if ctx.read().is_err() {
                    return;
                }
                while let Some(pr) = ctx.pending_request() {
                    if let PendingRequestResult::Request(req) = pr
                        && let Ok(Some(resp)) = handshaker.handle_request(req)
                    {
                        break 'hs resp;
                    }
                }
            };
            let mut converter = EisRequestConverter::new(&ctx, resp, 1);
            let handle = converter.handle().clone();
            let seat = handle.add_seat(
                Some("test"),
                DeviceCapability::Pointer
                    | DeviceCapability::PointerAbsolute
                    | DeviceCapability::Button
                    | DeviceCapability::Scroll
                    | DeviceCapability::Keyboard,
            );
            let _ = handle.flush();
            let mut devices = Vec::new();
            loop {
                if ctx.read().is_err() {
                    return;
                }
                while let Some(pr) = ctx.pending_request() {
                    if let PendingRequestResult::Request(req) = pr {
                        let _ = converter.handle_request(req);
                    }
                }
                while let Some(req) = converter.next_request() {
                    let mut log = seen.lock().unwrap();
                    match req {
                        EisRequest::Bind(b) if devices.is_empty() => {
                            for rects in &regions {
                                let dev = seat.add_device(
                                    Some("virt"),
                                    eis::device::DeviceType::Virtual,
                                    b.capabilities,
                                    |device| {
                                        for r in rects {
                                            device.device().region(r.0, r.1, r.2, r.3, 1.0);
                                        }
                                        if let Some((text, kbd)) = layout
                                            .and_then(layout_text)
                                            .zip(device.interface::<eis::Keyboard>())
                                        {
                                            let fd = memfd_with(text.as_bytes()).unwrap();
                                            kbd.keymap(
                                                eis::keyboard::KeymapType::Xkb,
                                                text.len() as u32,
                                                fd.as_fd(),
                                            );
                                        }
                                    },
                                );
                                dev.resumed();
                                devices.push(dev);
                            }
                            let _ = handle.flush();
                        }
                        EisRequest::DeviceStartEmulating(_) => log.push("start".into()),
                        EisRequest::PointerMotionAbsolute(m) => {
                            let on = devices.iter().position(|d| *d == m.device);
                            log.push(format!(
                                "abs {} {} {}",
                                on.map_or(-1, |i| i as i32),
                                m.dx_absolute as i32,
                                m.dy_absolute as i32
                            ));
                        }
                        EisRequest::PointerMotion(m) => log.push(format!("rel {} {}", m.dx, m.dy)),
                        EisRequest::Button(b) => log.push(format!(
                            "button {} {}",
                            b.button,
                            matches!(b.state, eis::button::ButtonState::Press)
                        )),
                        EisRequest::KeyboardKey(k) => log.push(format!(
                            "key {} {}",
                            k.key,
                            matches!(k.state, eis::keyboard::KeyState::Press)
                        )),
                        EisRequest::ScrollDiscrete(s) => {
                            log.push(format!("scroll {} {}", s.discrete_dx, s.discrete_dy));
                        }
                        _ => {}
                    }
                }
            }
        })
    }

    /// The injector, run against a minimal in-process EIS server, emits the protocol a
    /// compositor expects: it binds the seat, starts emulating before the first event, and
    /// sends absolute motion, buttons, keys, and discrete scroll with the values handed to it,
    /// each committed by a frame. A move carrying its fraction of the output is placed in the
    /// device's region, whose size and origin differ from the logical point's.
    #[test]
    fn injector_emits_the_expected_eis_protocol() {
        let (server_sock, client_sock) = UnixStream::pair().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let server = eis_server(
            server_sock,
            vec![vec![(12, 24, 2176, 2160)]],
            None,
            seen.clone(),
        );

        let injector =
            EiInjector::spawn(OwnedFd::from(client_sock), false).expect("injector binds a device");
        injector.pointer_motion_abs(400.0, 300.0, None);
        injector.pointer_motion_abs(1440.0, 672.0, Some((0.75, 0.75)));
        injector.pointer_button(0x110, true);
        injector.pointer_button(0x110, false);
        injector.key(38, None, true);
        injector.key(38, None, false);
        injector.pointer_axis_discrete(0, 1);
        std::thread::sleep(Duration::from_millis(400));
        drop(injector);
        server.join().unwrap();

        let got = seen.lock().unwrap().clone();
        assert!(
            got.contains(&"start".to_string()),
            "start_emulating: {got:?}"
        );
        assert!(
            got.contains(&"abs 0 400 300".to_string()),
            "absolute motion: {got:?}"
        );
        assert!(
            got.contains(&"abs 0 1644 1644".to_string()),
            "absolute motion placed in the device region: {got:?}"
        );
        assert!(
            got.contains(&"button 272 true".to_string()),
            "left press: {got:?}"
        );
        assert!(
            got.contains(&"button 272 false".to_string()),
            "left release: {got:?}"
        );
        assert!(
            got.contains(&"key 30 true".to_string()),
            "key press: {got:?}"
        );
        assert!(
            got.contains(&"key 30 false".to_string()),
            "key release: {got:?}"
        );
        assert!(
            got.contains(&"scroll 0 120".to_string()),
            "discrete scroll: {got:?}"
        );
    }

    /// With one absolute device per monitor, as Mutter gives each screencast stream, the
    /// injector sends each point on the device whose region holds it, so the second monitor's
    /// motion is not dropped on the first one's device, and a fraction is placed in the region
    /// of the device the point went to.
    #[test]
    fn injector_sends_each_point_on_the_device_of_its_monitor() {
        let (server_sock, client_sock) = UnixStream::pair().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let regions = vec![vec![(0, 0, 2544, 1318)], vec![(0, 1318, 2556, 1302)]];
        let server = eis_server(server_sock, regions, None, seen.clone());

        let injector =
            EiInjector::spawn(OwnedFd::from(client_sock), false).expect("injector binds a device");
        injector.pointer_motion_abs(100.0, 1400.0, None);
        injector.pointer_motion_abs(100.0, 100.0, None);
        injector.pointer_motion_abs(100.0, 1400.0, Some((0.5, 0.5)));
        std::thread::sleep(Duration::from_millis(400));
        drop(injector);
        server.join().unwrap();

        let got = seen.lock().unwrap().clone();
        assert!(
            got.contains(&"abs 1 100 1400".to_string()),
            "bottom monitor's device: {got:?}"
        );
        assert!(
            got.contains(&"abs 0 100 100".to_string()),
            "top monitor's device: {got:?}"
        );
        assert!(
            got.contains(&"abs 1 1278 1969".to_string()),
            "fraction placed in the bottom monitor's region: {got:?}"
        );
    }

    /// The motions an injector sends a server with one device per entry of `regions`.
    fn motions_sent(
        mutter: bool,
        regions: &[Vec<Rect>],
        inject: impl FnOnce(&EiInjector),
    ) -> Vec<String> {
        let (server_sock, client_sock) = UnixStream::pair().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let server = eis_server(server_sock, regions.to_vec(), None, seen.clone());
        let injector =
            EiInjector::spawn(OwnedFd::from(client_sock), mutter).expect("injector binds a device");
        std::thread::sleep(Duration::from_millis(100));
        inject(&injector);
        std::thread::sleep(Duration::from_millis(300));
        drop(injector);
        server.join().unwrap();
        let seen = seen.lock().unwrap();
        seen.iter().filter(|l| *l != "start").cloned().collect()
    }

    /// A fresh Mutter has the pointer in GNOME's hot corner, and so may a hand have left it at the
    /// edges beside: the first motion away must not open the overview. It clears one barrier, then
    /// the other, each straight away from it.
    #[test]
    fn the_pointer_leaves_the_hot_corner_one_barrier_at_a_time() {
        let screen = [vec![(0, 0, 1280, 720)]];
        let got = motions_sent(true, &screen, |i| {
            let to = |x, y| i.pointer_motion_abs(x, y, None);
            to(672.0, 380.0);
            to(0.0, 10.0);
            to(672.0, 380.0);
            to(20.0, 0.0);
            to(672.0, 380.0);
            i.pointer_motion_abs(0.0, 0.0, Some((0.0, 0.0)));
            i.pointer_button(0x110, true);
            to(672.0, 380.0);
            i.pointer_motion(-900.0, -900.0);
            to(672.0, 380.0);
        });
        assert_eq!(
            got,
            [
                "rel 0 1",
                "rel 1 0",
                "abs 0 672 380",
                "abs 0 0 10",
                "rel 1 0",
                "abs 0 672 380",
                "abs 0 20 0",
                "rel 0 1",
                "abs 0 672 380",
                "abs 0 0 0",
                "button 272 true",
                "rel 0 1",
                "rel 1 0",
                "abs 0 672 380",
                "rel -900 -900",
                "rel 0 1",
                "rel 1 0",
                "abs 0 672 380",
            ]
        );
    }

    /// What goes into the corner, along an edge, or straight away from it is sent as it is.
    #[test]
    fn the_pointer_goes_into_the_hot_corner_and_along_the_edges_unaided() {
        let path = [
            (300.0, 300.0),
            (2.0, 2.0),
            (0.0, 0.0),
            (0.0, 0.0),
            (0.0, 30.0),
            (0.0, 5.0),
            (0.0, 0.0),
            (40.0, 0.0),
            (0.0, 0.0),
            (0.0, 20.0),
            (90.0, 20.0),
        ];
        let got = motions_sent(true, &[vec![(0, 0, 1280, 720)]], |i| {
            for (x, y) in path {
                i.pointer_motion_abs(x, y, None);
            }
        });
        let sent: Vec<_> = path.iter().map(|(x, y)| format!("abs 0 {x} {y}")).collect();
        assert_eq!(got[2..], sent);
    }

    /// Each monitor with nothing left of it and above has a corner of its own, which is at that
    /// monitor's edges; what Mutter drops moves nothing.
    #[test]
    fn the_hot_corner_of_another_monitor_is_at_its_own_edges() {
        let screens = [vec![(0, 900, 1280, 720)], vec![(1280, 100, 1280, 720)]];
        let got = motions_sent(true, &screens, |i| {
            let to = |x, y| i.pointer_motion_abs(x, y, None);
            to(1280.0, 100.0);
            to(1500.0, 300.0);
            to(0.0, 900.0);
            to(1500.0, 300.0);
            to(500.0, 100.0);
            to(1500.0, 400.0);
        });
        assert_eq!(
            got[2..],
            [
                "abs 1 1280 100",
                "rel 0 1",
                "rel 1 0",
                "abs 1 1500 300",
                "abs 0 0 900",
                "rel 1 0",
                "abs 1 1500 300",
                "abs 0 500 100",
                "rel 0 1",
                "rel 1 0",
                "abs 1 1500 400",
            ]
        );
    }

    /// Another compositor has no such corner, and gets the motions alone.
    #[test]
    fn the_pointer_takes_no_steps_on_other_compositors() {
        let got = motions_sent(false, &[vec![(0, 0, 1280, 720)]], |i| {
            i.pointer_motion_abs(0.0, 0.0, None);
            i.pointer_motion_abs(672.0, 380.0, None);
        });
        assert_eq!(got, ["abs 0 0 0", "abs 0 672 380"]);
    }
}
