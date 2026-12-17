/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

/**
 * The page asks for a microphone or a camera only where the server takes one.
 * A browser shows its prompt and its recording indicator for every
 * `getUserMedia`, so one made under a device the server has locked off tells
 * the user they are recorded by a desktop that hears nothing.
 *
 * The dashboard's `useStreamSettings` runs over a stand-in for React's hooks,
 * with the audio device card's one effect (`ensureAudioDevices`, again each
 * time it changes), in both transports: the card opened before and after the
 * server's settings arrive. The starts of both uplinks run as each core has
 * them: the WebSockets core's functions cut out of its source, the WebRTC
 * client's methods without the transceivers a locked-off device is refused.
 *
 * Prints one PASS/FAIL line per check and exits non-zero if any failed.
 * @module
 */
import { existsSync } from 'node:fs';
import { registerHooks } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import vm from 'node:vm';
import * as conditionalSettings from '../../web/selkies-web-core/lib/conditional-settings.ts';
import { type Fields, fields, isRecord } from '../../web/selkies-web-core/lib/narrow.ts';
import { CORE, declaration, readSource } from './core_source.ts';
import { bare, type StandIn } from './stand_in.ts';

const SRC = join(import.meta.dirname, '..', '..', 'web', 'selkies-dashboard', 'src');

let passed = 0;
let failed = 0;

/** Prints one check's line and counts it. */
function check(label: string, got: unknown, want: unknown): void {
    const ok = JSON.stringify(got) === JSON.stringify(want);
    if (ok) passed++;
    else failed++;
    console.log(`${ok ? 'PASS' : 'FAIL'}  [capture-prompt] ${label}  ${JSON.stringify(ok ? got : { got, want })}`);
}

/** Calls a function that is known by its name alone. */
function call(fn: unknown, ...args: unknown[]): unknown {
    if (typeof fn !== 'function') throw new Error('not a function');
    return Reflect.apply(fn, undefined, args);
}

const settle = (): Promise<void> => new Promise((r) => setTimeout(r, 5));

// The page: what it asked the browser for, and what it posted to the core.
let asked: string[] = [];
let posted: Fields[] = [];
/** Whether the browser names its devices, as it does once the page was given a microphone. */
let named = false;
const listeners = new Set<(event: { origin: string; data: unknown }) => void>();
const ORIGIN = 'https://desktop';
const device = (kind: MediaDeviceKind, id: string): MediaDeviceInfo =>
    ({ kind, deviceId: named ? id : '', label: named ? `The ${id}` : '', groupId: '', toJSON: () => ({}) });
const mediaDevices: StandIn<MediaDevices> = {
    getUserMedia: (constraints?: MediaStreamConstraints) => {
        asked.push(...(['audio', 'video'] as const).filter((kind) => constraints?.[kind]));
        named = true;
        return Promise.resolve({ getTracks: () => [] });
    },
    enumerateDevices: () => Promise.resolve([device('audioinput', 'mic'), device('audiooutput', 'speaker')]),
};
const stored = new Map<string, string>();
const page = {
    location: { origin: ORIGIN, href: `${ORIGIN}/`, pathname: '/', hash: '', search: '' },
    devicePixelRatio: 1,
    __SELKIES_STREAMING_MODE__: '',
    addEventListener: (type: string, fn: (event: { origin: string; data: unknown }) => void): void => { if (type === 'message') listeners.add(fn); },
    removeEventListener: (_type: string, fn: (event: { origin: string; data: unknown }) => void): void => { listeners.delete(fn); },
    postMessage: (data: unknown): void => {
        posted.push(fields(data));
        for (const fn of [...listeners]) fn({ origin: ORIGIN, data });
    },
};
class MediaElement { setSinkId(): void {} }
for (const [name, value] of Object.entries({
    window: page,
    navigator: { language: 'en', userAgent: '', platform: '', mediaDevices },
    localStorage: { getItem: (key: string) => stored.get(key) ?? null, setItem: (key: string, value: string) => { stored.set(key, value); },
        removeItem: (key: string) => { stored.delete(key); } },
    HTMLMediaElement: MediaElement,
})) Object.defineProperty(globalThis, name, { configurable: true, value });

/** One mounted hook: its cells in call order, rendered again until no state changes. */
class Mounted {
    static current: Mounted;
    private cells: { value?: unknown; deps?: readonly unknown[] }[] = [];
    private at = 0;
    private dirty = true;
    private effects: (() => void)[] = [];
    private hook: () => unknown;
    private result: Fields = {};
    constructor(hook: () => unknown) { this.hook = hook; }

    /** The next cell in call order, and whether its dependencies moved since it was filled. */
    private next(deps?: readonly unknown[]): { cell: { value?: unknown }; stale: boolean } {
        const cell = this.cells[this.at++] ??= {};
        const stale = !('value' in cell) || !deps || !cell.deps || deps.some((d, i) => !Object.is(d, cell.deps?.[i]));
        cell.deps = deps;
        return { cell, stale };
    }
    state(init: unknown): [unknown, (value: unknown) => void] {
        const { cell } = this.next();
        if (!('value' in cell)) cell.value = typeof init === 'function' ? call(init) : init;
        return [cell.value, (value) => {
            const made = typeof value === 'function' ? call(value, cell.value) : value;
            if (!Object.is(made, cell.value)) { cell.value = made; this.dirty = true; }
        }];
    }
    memo(make: () => unknown, deps: readonly unknown[]): unknown {
        const { cell, stale } = this.next(deps);
        if (stale) cell.value = make();
        return cell.value;
    }
    effect(run: () => unknown, deps?: readonly unknown[]): void {
        const { cell, stale } = this.next(deps);
        if (!stale) return;
        this.effects.push(() => {
            if (typeof cell.value === 'function') call(cell.value);
            cell.value = run();
        });
    }
    /** What the hook returns once every state change and effect of it is in. */
    render(): Fields {
        while (this.dirty || this.effects.length) {
            this.dirty = false;
            this.at = 0;
            this.effects = [];
            Mounted.current = this;
            this.result = fields(this.hook());
            if (!this.dirty) for (const effect of this.effects.splice(0)) effect();
        }
        return this.result;
    }
}
Object.assign(globalThis, {
    reactStandIn: {
        useState: (init: unknown) => Mounted.current.state(init),
        useRef: (init: unknown) => Mounted.current.memo(() => ({ current: init }), []),
        useMemo: (make: () => unknown, deps: readonly unknown[]) => Mounted.current.memo(make, deps),
        useCallback: (fn: unknown, deps: readonly unknown[]) => Mounted.current.memo(() => fn, deps),
        useEffect: (run: () => unknown, deps?: readonly unknown[]) => Mounted.current.effect(run, deps),
        useEffectEvent: (fn: unknown) => fn,
    },
});
// The dashboard's own imports: React, and `@/` for its source directory. A
// query on the settings module is handed on, so each page has its modules afresh.
registerHooks({
    resolve: (specifier, context, next) => {
        if (specifier === 'react') {
            return { shortCircuit: true, url: 'data:text/javascript,export const { useState, useRef, useMemo, useCallback, useEffect, useEffectEvent } = globalThis.reactStandIn;' };
        }
        if (!specifier.startsWith('@/')) return next(specifier, context);
        const file = ['.ts', '.tsx'].map((ext) => join(SRC, specifier.slice(2) + ext)).find((path) => existsSync(path));
        if (!file) throw new Error(`${specifier} not found`);
        return next(pathToFileURL(file).href + new URL(context.parentURL ?? 'file:///').search, context);
    },
});

let pages = 0;
/** A dashboard with its audio device card open: the server's settings as they come, and what the card has. */
async function openCard(mode: string): Promise<{ settings: (payload: Fields) => Promise<void>; card: () => Fields }> {
    asked = [];
    posted = [];
    named = false;
    listeners.clear();
    stored.clear();
    page.__SELKIES_STREAMING_MODE__ = mode;
    const module: unknown = await import(`${pathToFileURL(join(SRC, 'state', 'settings.ts')).href}?page=${pages++}`);
    const hook = new Mounted(() => call(fields(module).useStreamSettings));
    let ensured: unknown = null;
    const run = async (): Promise<void> => {
        for (let i = 0; i < 5; i++) {
            const { ensureAudioDevices } = hook.render();
            if (ensured !== ensureAudioDevices) call(ensured = ensureAudioDevices);
            await settle();
        }
    };
    await run();
    return {
        settings: async (payload) => { page.postMessage({ type: 'serverSettings', payload }); await run(); },
        card: () => hook.render(),
    };
}
/** The devices a list of the card names. */
const ids = (list: unknown): unknown[] => (Array.isArray(list) ? list.map((entry: unknown) => fields(entry).deviceId) : []);

const ON = { audio_enabled: { value: true, locked: false } };
const ALLOWED = { ...ON, microphone_enabled: { value: true, locked: false } };
const TOGGLE = { ...ON, microphone_enabled: { value: false, locked: false } };
const LOCKED = { ...ON, microphone_enabled: { value: false, locked: true } };
const NO_AUDIO = { audio_enabled: { value: false, locked: true }, microphone_enabled: { value: false, locked: false } };

for (const mode of ['websockets', 'webrtc']) {
    for (const [what, payload] of Object.entries({ 'the microphone locked off': LOCKED, 'audio off': NO_AUDIO })) {
        const { settings, card } = await openCard(mode);
        check(`${mode}: a card opened before the settings arrive asks for nothing`, asked, []);
        await settings(payload);
        check(`${mode}, ${what}: the card asks for nothing`, asked, []);
        check(`${mode}, ${what}: the card has no microphone to pick, and an output`,
            [fields(card().show).audioInput, card().isOutputSelectionSupported, card().audioDeviceError], [false, true, null]);
        await settings(ALLOWED);
        check(`${mode}, ${what}: a server that then takes one is asked for, once`, [asked, ids(card().audioInputDevices)], [['audio'], ['mic']]);
    }
    for (const [what, payload] of Object.entries({ 'the microphone on': ALLOWED, 'the microphone off and the user\'s to switch on': TOGGLE })) {
        const { settings, card } = await openCard(mode);
        await settings(payload);
        await settings({ ...payload });
        check(`${mode}, ${what}: the card asks once`, asked, ['audio']);
        check(`${mode}, ${what}: and lists both kinds`,
            [fields(card().show).audioInput !== false, ids(card().audioInputDevices), ids(card().audioOutputDevices)], [true, ['mic'], ['speaker']]);
        check(`${mode}, ${what}: in the page's own lists`, card().chooseAudioOutput ?? null, null);
    }
    // Firefox: the browser's own list of outputs, which needs no microphone.
    let pick: () => Promise<unknown> = () => Promise.resolve({ kind: 'audiooutput', deviceId: 'hall', label: 'Hall' });
    Object.assign(mediaDevices, { selectAudioOutput: () => pick() });
    const { settings, card } = await openCard(mode);
    await settings(LOCKED);
    if (typeof card().chooseAudioOutput === 'function') {
        call(card().chooseAudioOutput);
        await settle();
    }
    const picks = (): unknown[] => posted.filter((m) => m.type === 'audioDeviceSelected').map((m) => [m.context, m.deviceId]);
    check(`${mode}: an output picked in the browser's list goes to the core`,
        [asked, picks(), card().selectedOutputDeviceId, ids(card().audioOutputDevices)], [[], [['output', 'hall']], 'hall', ['hall']]);
    pick = () => Promise.reject(new DOMException('closed', 'NotAllowedError'));
    const { warn } = console;
    console.warn = (): void => {};
    if (typeof card().chooseAudioOutput === 'function') {
        call(card().chooseAudioOutput);
        await settle();
    }
    console.warn = warn;
    check(`${mode}: that list closed without a pick changes nothing`,
        [picks().length, card().selectedOutputDeviceId, card().audioDeviceError], [1, 'hall', null]);
    Reflect.deleteProperty(mediaDevices, 'selectAudioOutput');
}

/**
 * Runs a start of the WebSockets core over the settings it last had.
 * @param name The function.
 * @param settings The `server_settings` payload, null before one came.
 * @returns What it asked the browser for.
 */
async function startedOver(name: string, settings: Fields | null): Promise<string[]> {
    asked = [];
    const names: Fields = {
        ...conditionalSettings, lastServerSettings: settings, isSharedMode: false, isMicrophoneActive: false, micPending: null,
        webcamCapture: null, websocket: null, navigator: { mediaDevices },
        WebcamCapture: class { start(): void { asked.push('video'); } },
    };
    // The function's other names are the core's, which nothing here reads: each is a function that does nothing.
    const scope = new Proxy(names, {
        has: (_, key) => typeof key === 'string' && (key in names || !(key in globalThis)),
        get: (_, key) => (typeof key === 'string' ? (key in names ? names[key] : (): void => {}) : undefined),
    });
    const source = declaration(readSource(CORE), name);
    const { error } = console;
    console.error = (): void => {};
    await call(vm.runInThisContext(`(function (core) { with (core) { return (${name === 'startMicrophoneCapture' ? 'async ' : ''}${source})(); } })`), scope);
    console.error = error;
    return asked;
}
for (const [name, kind, key] of [['startMicrophoneCapture', 'audio', 'microphone_enabled'], ['startWebcamCapture', 'video', 'webcam_enabled']]) {
    check(`websockets: ${name} before the settings arrive`, await startedOver(name, null), []);
    check(`websockets: ${name} with the device locked off`, await startedOver(name, { ...ON, [key]: { value: false, locked: true } }), []);
    check(`websockets: ${name} with the device off and the user's to switch on`, await startedOver(name, { ...ON, [key]: { value: false, locked: false } }), [kind]);
    check(`websockets: ${name} with the device on`, await startedOver(name, { ...ON, [key]: { value: true, locked: true } }), [kind]);
}
check('websockets: startMicrophoneCapture with audio off', await startedOver('startMicrophoneCapture', NO_AUDIO), []);

Object.assign(globalThis, { document: {} });
const { WebRTCClient } = await import('../../web/selkies-web-core/lib/webrtc.ts');
for (const [name, start] of Object.entries({
    setMicrophone: (client: InstanceType<typeof WebRTCClient>) => client.setMicrophone(true),
    setWebcam: (client: InstanceType<typeof WebRTCClient>) => client.setWebcam(true),
})) {
    asked = [];
    const refused = await start(bare<InstanceType<typeof WebRTCClient>>(WebRTCClient)).then(() => false, (e: unknown) => isRecord(e));
    check(`webrtc: ${name} on a server that offered no line for it`, [refused, asked], [true, []]);
}

console.log(`[capture-prompt] ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
