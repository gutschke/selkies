/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

// IME client paths: replayed composition traces must type the same text the
// IME committed locally, on every platform branch.
//
// Two event anatomies are replayed as DOM events against the real input.ts in
// Chromium (platform-spoofed via CDP where a branch needs it):
//
// - Real IBus (Linux Chrome): the commit arrives as textInput AFTER an
//   empty-data compositionend. A handler that only listens for textInput on
//   Linux erases every committed syllable a Chrome client sends from
//   Windows/macOS -- the "keeps replacing one symbol" report.
// - CDP-style (insertText API): textInput and compositionend BOTH carry the
//   commit. The end must see the stamp and clear the preedit instead of
//   typing the text a second time.
//
// The preedit is shown in a box on the page and none of it goes out: no letter
// and no BackSpace, which a remote program that completes inline or acts on
// each key would not take back. Only the commit is sent, once, one of several
// CJK characters as one text commit, which the server binds in one keymap
// change.
//
// A dashboard soft modifier is then held over the two soft-keyboard
// anatomies: Android Chromium reports a tap as keyCode 229 with no key or code
// and the letter only as the assist input's text, iOS names the key on the
// keydown and echoes it as text. Both must reach the wire as the one key under
// the held Control, neither dropped nor typed twice.
//
// Finally the two soft-keyboard anatomies of the assist field itself, captured
// from an iPad and an Android phone: iOS keeps the Pinyin preedit in the field
// as composition text (syllables set apart by U+2006), shortens it on
// Backspace, replaces it with the picked candidate, and confirms as a
// deleteCompositionText followed by an insertFromComposition of the same
// text; Android commits each letter as plain insertText with no composition at
// all. The wire must carry the preedit as a rolling diff and the commit
// exactly once.
//
// The page is tools/ime_client_page.html.
import type { Browser, Page } from '@playwright/test';
import { chromium, test, webkit } from '@playwright/test';

import { launchBrowser } from '../lib/browsers.ts';
import { Checks } from '../lib/checks.ts';
import { REPO, sleep } from '../lib/env.ts';
import { serveTypeScript } from '../lib/static.ts';
import { within } from '../lib/stream.ts';

const PAGE = '/tests/tools/ime_client_page.html';

type Step = readonly (string | null)[];
type Group = Step[];

// Captured on Linux Chrome with a live ibus-hangul engine: the preedit rolls
// forward, cancels to an empty update, compositionend arrives data-less, and
// the commit rides the textInput after it.
const IBUS_SYLLABLE: readonly (readonly [string, string])[] = [
    ['compositionupdate', 'PRE1'],
    ['compositionupdate', 'FULL'],
    ['compositionupdate', ''],
    ['textInput', ''],
    ['compositionend', ''],
    ['textInput', 'FULL'],
];
// CDP-driven anatomy: the commit is in textInput and in the compositionend data.
const CDP_SYLLABLE: readonly (readonly [string, string])[] = [
    ['compositionupdate', 'PRE1'],
    ['compositionupdate', 'FULL'],
    ['textInput', 'FULL'],
    ['compositionend', 'FULL'],
];

const groups = (template: readonly (readonly [string, string])[], syllables: readonly (readonly [string, string])[]): Group[] =>
    syllables.map(([p, f]) => template.map(([kind, data]) => [kind, data.replace('PRE1', p).replace('FULL', f)]));

const IBUS_GROUPS = groups(IBUS_SYLLABLE, [['ㅎ', '한'], ['ㄱ', '글'], ['ㅇ', '안'], ['ㄴ', '녕']]);
const CDP_GROUPS = groups(CDP_SYLLABLE, [['ㅎ', '한'], ['ㄱ', '글']]);
const IBUS_EXPECT = '한글안녕';
const IBUS_PROBES = ['', '한', '한글', '한글안'];
const IBUS_PROBE_IDX = 1;
const CDP_EXPECT = '한글';

const WIN_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const CROS_UA = 'Mozilla/5.0 (X11; CrOS x86_64 14541.0.0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const MAC_UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const SOFT_CHORD_EXPECT = ['kd,65507', 'kd,99', 'ku,99', 'ku,65507'];

const SEP = '\u2006';
// iPad, Chinese Pinyin keyboard: d d d, Backspace, candidate 大的.
const IOS_ASSIST: Step[] = [
    ['keydown', 'd'],
    ['compositionstart', ''],
    ['compositionupdate', 'd'],
    ['input', 'd', 'd', 'insertCompositionText'],
    ['keyup', 'd'],
    ['keydown', 'd'],
    ['compositionupdate', `d${SEP}d`],
    ['input', `d${SEP}d`, `d${SEP}d`, 'insertCompositionText'],
    ['keyup', 'd'],
    ['keydown', 'd'],
    ['compositionupdate', ['d', 'd', 'd'].join(SEP)],
    ['input', ['d', 'd', 'd'].join(SEP), ['d', 'd', 'd'].join(SEP), 'insertCompositionText'],
    ['keyup', 'd'],
    ['keydown', 'Backspace'],
    ['compositionupdate', `d${SEP}d`],
    ['input', `d${SEP}d`, `d${SEP}d`, 'insertCompositionText'],
    ['keyup', 'Backspace'],
    ['compositionupdate', '大的'],
    ['input', '大的', '大的', 'insertCompositionText'],
    ['input', null, '', 'deleteCompositionText'],
    ['textInput', '大的'],
    ['input', '大的', '大的', 'insertFromComposition'],
    ['compositionend', '大的'],
];
const IOS_ASSIST_EXPECT = '大的';
// Android, Gboard Chinese keyboard: the picked word arrives as plain text,
// and an English keyboard commits letter by letter the same way.
const ANDROID_ASSIST: Step[] = [
    ['keydown', 'Unidentified'],
    ['textInput', '得到的'],
    ['input', '得到的', '得到的', 'insertText'],
    ['keyup', 'Unidentified'],
    ['keydown', 'Unidentified'],
    ['textInput', ' '],
    ['input', ' ', ' ', 'insertText'],
    ['keyup', 'Unidentified'],
    ['keydown', 'Unidentified'],
    ['textInput', 'x'],
    ['input', 'x', 'x', 'insertText'],
    ['keyup', 'Unidentified'],
];
const ANDROID_ASSIST_EXPECT = '得到的 x';

interface Replay {
    name: string;
    groups: Group[];
    expect: string;
    mid?: string[];
}

const IBUS: Replay = { name: 'ibus anatomy', groups: IBUS_GROUPS, expect: IBUS_EXPECT, mid: IBUS_PROBES };
const CDP: Replay = { name: 'cdp anatomy', groups: CDP_GROUPS, expect: CDP_EXPECT };

const js = (page: Page, code: string): Promise<unknown> => within(page.evaluate(code));
const call = (page: Page, fn: string, ...args: unknown[]): Promise<unknown> => js(page, `window.${fn}(${args.map((a) => JSON.stringify(a)).join(', ')})`);
const strings = (v: unknown): string[] => (Array.isArray(v) ? v.filter((m): m is string => typeof m === 'string') : []);
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
const r = (v: unknown): string => JSON.stringify(v);

async function ready(page: Page, url: string): Promise<void> {
    await page.goto(`${url}${PAGE}`);
    await page.waitForFunction('window.__ready === true || window.__errs.length > 0', undefined, { timeout: 15_000 });
}

async function runBranch(res: Checks, url: string, tag: string, platform: string | null, ua: string | null, replays: readonly Replay[], engine: 'chromium' | 'firefox' | 'webkit' = 'chromium'): Promise<boolean> {
    const browser: Browser = engine === 'firefox' ? await launchBrowser('firefox') : await (engine === 'webkit' ? webkit : chromium).launch({ headless: true });
    try {
        const context = await browser.newContext(ua ? { userAgent: ua } : {});
        const page = await context.newPage();
        if (platform && engine === 'chromium') {
            const cdp = await context.newCDPSession(page);
            await cdp.send('Emulation.setUserAgentOverride', { userAgent: ua ?? '', platform });
        }
        await ready(page, url);
        const errs = strings(await js(page, 'window.__errs'));
        res.check(`${tag}: input.ts constructs`, errs.length === 0, errs);
        if (errs.length) return false;
        let ok = true;
        for (const replay of replays) {
            await js(page, 'window.__sent = []');
            let midOk = true;
            if (replay.mid) {
                await call(page, '__replayWithProbe', replay.groups, IBUS_PROBE_IDX);
                await sleep(400);
                const gotMid = await js(page, 'window.__mid');
                midOk = same(gotMid, replay.mid);
                res.check(`${tag}: mid-syllable only the syllables before it are sent`, midOk, `mid=${r(gotMid)} expect=${r(replay.mid)}`);
            } else {
                await call(page, '__replay', replay.groups);
                await sleep(400);
            }
            const got = await js(page, 'window.__decodeWire()');
            const one = got === replay.expect;
            ok = ok && one && midOk;
            res.check(`${tag}: ${replay.name} mirrors local text remotely`, one, `remote=${r(got)} expect=${r(replay.expect)}`);
        }
        await js(page, 'window.__sent = []');
        await js(page, "window.__dispatch('compositionstart', ''); window.__dispatch('compositionupdate', '한');");
        const box = "(window.__input._compositionBox ? window.__input._compositionBox.textContent : null)";
        const during = [await js(page, box), await js(page, 'window.__sent.length')];
        await js(page, "window.__dispatch('compositionend', '')");
        const after = [await js(page, box), await js(page, 'window.__sent.length')];
        const shown = same([during, after], [['한', 0], [null, 0]]);
        ok = ok && shown;
        res.check(`${tag}: a preedit stage shows on the page alone, and a cancel leaves nothing`, shown, `during=${r(during)} after=${r(after)}`);
        await js(page, 'window.__sent = []');
        // The commit rides the end, or the textInput after a clear-only end where the engine commits there.
        await js(page, `(() => {
            window.__dispatch('compositionstart', ''); window.__dispatch('compositionupdate', 'nihao');
            window.__dispatch('compositionend', '你好');
            if (!window.__sent.some((m) => m.startsWith('co,'))) {
                try { window.__dispatch('textInput', '你好'); } catch (e) { /* no TextEvent */ }
            }
        })()`);
        await sleep(350);
        const commits = strings(await js(page, 'window.__sent')).filter((m) => m.startsWith('co,'));
        const whole = same(commits, ['co,end,你好']);
        ok = ok && whole;
        res.check(`${tag}: a commit of several CJK characters goes as one text commit`, whole, `commits=${r(commits)}`);
        await js(page, 'window.__sent = []');
        // Blink's order for a commit (CDP's insertText too): the last update carries it, then textInput and the end.
        await js(page, `(() => {
            window.__dispatch('compositionstart', ''); window.__dispatch('compositionupdate', 'nihao');
            window.__dispatch('compositionupdate', '你好');
            try { window.__dispatch('textInput', '你好'); } catch (e) { /* no TextEvent */ }
            window.__dispatch('compositionend', '你好');
        })()`);
        await sleep(350);
        const sent = strings(await js(page, 'window.__sent'));
        const once = same(sent.filter((m) => m.startsWith('co,')), ['co,end,你好'])
            && !sent.some((m) => m.startsWith('kd,')) && (await js(page, 'window.__decodeWire()')) === '你好';
        ok = ok && once;
        res.check(`${tag}: a commit the last update showed is sent once, with no key for the preedit`, once, `sent=${r(sent.filter((m) => !m.startsWith('ku,')))}`);
        return ok;
    } finally {
        await browser.close();
    }
}

/**
 * The assist field's iOS and Android anatomies mirror the local text once,
 * and the field empties after. Run in WebKit, the only engine whose
 * InputEvent carries iOS's `deleteCompositionText` and
 * `insertFromComposition` names, and in Chromium, which blanks them, so the
 * handler is shown not to depend on either.
 */
async function runAssist(res: Checks, url: string, engine: 'chromium' | 'webkit'): Promise<void> {
    const browser = await (engine === 'webkit' ? webkit : chromium).launch({ headless: true });
    try {
        const page = await browser.newPage();
        await ready(page, url);
        for (const [name, steps, expect] of [['ios pinyin', IOS_ASSIST, IOS_ASSIST_EXPECT], ['android', ANDROID_ASSIST, ANDROID_ASSIST_EXPECT]] as const) {
            await js(page, 'window.__sent = []');
            await call(page, '__assistReplay', steps);
            await sleep(300);
            const got = await js(page, 'window.__decodeWire()');
            res.check(`${engine}: assist ${name} mirrors local text remotely`, got === expect, `remote=${r(got)} expect=${r(expect)}`);
            const sent = strings(await js(page, 'window.__sent'));
            const commits = sent.filter((m) => m === `kd,${0x01000000 + (expect.codePointAt(0) ?? 0)}`).length;
            res.check(`${engine}: assist ${name} types the commit once, not erased and retyped`, commits === 1, `presses=${commits} wire=${r(sent)}`);
            const value = await js(page, 'window.__assistValue()');
            res.check(`${engine}: assist ${name} leaves the field empty`, value === '', r(value));
        }
    } finally {
        await browser.close();
    }
}

/** A soft Control over an Android and an iOS soft-keyboard tap, on the wire as Ctrl+c once. */
async function runSoftChord(res: Checks, url: string): Promise<void> {
    const browser = await chromium.launch({ headless: true });
    try {
        const page = await browser.newPage();
        await ready(page, url);
        for (const platform of ['android', 'ios']) {
            await js(page, 'window.__sent = []');
            const got = await call(page, '__softChord', platform);
            res.check(`soft Control over a ${platform} keyboard tap sends Ctrl+c once`, same(got, SOFT_CHORD_EXPECT), `wire=${r(got)}`);
        }
    } finally {
        await browser.close();
    }
}

/**
 * The host IME places its candidates at the composition's caret, so a click on
 * the stream moves the overlay's caret there (selkies#667): an IME composition
 * started after a click at (900, 500) on a 1280x720 overlay laid out as the
 * client lays it out has its caret at the click, not at the overlay's left
 * edge. Read with caretPositionFromPoint, which Chromium answers inside a text
 * control.
 */
async function runAnchor(res: Checks, url: string): Promise<void> {
    const browser = await chromium.launch({ headless: true });
    try {
        const page = await browser.newPage({ viewport: { width: 1280, height: 720 } });
        await ready(page, url);
        await page.addStyleTag({ content: 'body { margin: 0 } #overlayInput { position: absolute; top: 0; left: 0; width: 1280px; height: 720px; padding: 0; margin: 0; border: none; opacity: 0 }' });
        await js(page, 'window.__input.attach_context()');
        const caretAt = async (x: number, y: number): Promise<number[] | null> => {
            const rect = await js(page, `(() => {
                const p = document.caretPositionFromPoint(${x}, ${y});
                const r = p && p.offsetNode && p.offsetNode.id === 'overlayInput' ? p.getClientRect() : null;
                return r ? [Math.round(r.left), Math.round(r.top), Math.round(r.bottom)] : null;
            })()`);
            return Array.isArray(rect) ? rect.filter((n): n is number => typeof n === 'number') : null;
        };
        for (const [x, y] of [[900, 500], [200, 120]] as const) {
            await page.mouse.click(x, y);
            const cdp = await page.context().newCDPSession(page);
            await cdp.send('Input.imeSetComposition', { text: '漢字', selectionStart: 2, selectionEnd: 2 });
            await sleep(100);
            const caret = await caretAt(x, y);
            res.check(`a composition after a click at (${x}, ${y}) starts its caret there`,
                      caret !== null && Math.abs(caret[0] - x) <= 2 && caret[1] <= y && y <= caret[2], `caret=${r(caret)}`);
            const box = await js(page, `(() => {
                const b = window.__input._compositionBox;
                const q = b && b.getBoundingClientRect();
                return q ? [b.textContent, q.left <= ${x} && ${x} <= q.right, q.top <= ${y} && ${y} <= q.bottom] : null;
            })()`);
            res.check(`and its text shows in a box there (${x}, ${y})`, same(box, ['漢字', true, true]), `box=${r(box)}`);
            await cdp.send('Input.insertText', { text: '' });
            await js(page, "document.getElementById('overlayInput').value = ''");
            await cdp.detach();
        }
        // The carets a session tells around a click, on a stream shown 1:1. Firefox tells the field left once more.
        await js(page, "window.__input._streamBox = () => ({ left: 0, top: 0, width: 1280, height: 720, scaleX: 1, scaleY: 1 })");
        const boxAfter = async (carets: readonly string[], click: readonly [number, number], key: boolean, then: readonly string[]): Promise<unknown> => {
            for (const caret of carets) await call(page, '__caret', caret);
            await page.mouse.click(click[0], click[1]);
            if (key) await js(page, "window.__input._sendMomentaryKey(0x61)");
            for (const caret of then) await call(page, '__caret', caret);
            await js(page, "window.__dispatch('compositionstart', ''); window.__dispatch('compositionupdate', 'fir')");
            const at = await js(page, `(() => {
                const q = window.__input._compositionBox.getBoundingClientRect();
                return [Math.round(q.left), Math.round(q.top + q.height / 2)];
            })()`);
            await js(page, "window.__dispatch('compositionend', '')");
            await sleep(50);
            return at;
        };
        const near = (v: unknown, x: number, y: number): boolean =>
            Array.isArray(v) && Math.abs(Number(v[0]) - x) <= 12 && Math.abs(Number(v[1]) - y) <= 2;
        const old = 'caret,primary,558,500,0,20';
        for (const [label, at, x, y] of [
            ['the old field told again after a click elsewhere is passed over for the click', await boxAfter([old], [600, 333], false, ['caret,none', old]), 600, 333],
            ['a caret on a line not known before is taken, wherever the click was', await boxAfter([old], [600, 333], false, ['caret,none', 'caret,primary,200,100,1,20']), 200, 110],
            ['a click back into the line known before takes its caret', await boxAfter([old], [700, 512], false, ['caret,none', old]), 558, 510],
            ['a click that takes no focus leaves the caret', await boxAfter([old], [600, 333], false, []), 558, 510],
            ['after a key the caret told is taken', await boxAfter([old], [600, 333], true, ['caret,none', old]), 558, 510],
        ] as const) res.check(label, near(at, x, y), `box=${r(at)} expect about ${x},${y}`);
    } finally {
        await browser.close();
    }
}

/**
 * The field an IME composes in: held through clicks, taken back by a key typed
 * with nothing focused, and on ChromeOS a new one to the input method after a
 * click and when the window gets the focus. Never renewed while composing.
 */
async function runFieldFocus(res: Checks, url: string, chromeOS: boolean): Promise<void> {
    const browser = await chromium.launch({ headless: true });
    const name = chromeOS ? 'chromeos' : 'linux';
    try {
        const context = await browser.newContext({ viewport: { width: 1280, height: 720 }, ...(chromeOS ? { userAgent: CROS_UA } : {}) });
        const page = await context.newPage();
        await ready(page, url);
        await page.addStyleTag({ content: 'body { margin: 0 } #overlayInput { position: absolute; top: 0; left: 0; width: 1280px; height: 720px; opacity: 0 }' });
        await js(page, 'window.__input.attach_context()');
        await js(page, `(() => {
            window.__focused = 0;
            document.getElementById('overlayInput').addEventListener('focus', () => window.__focused++);
        })()`);
        const at = (): Promise<unknown> => js(page, 'document.activeElement.id');
        const renewed = async (act: () => Promise<unknown>): Promise<unknown> => {
            await js(page, 'window.__focused = 0');
            await act();
            await sleep(30);
            return js(page, 'window.__focused');
        };
        const times = chromeOS ? 1 : 0;
        let n = await renewed(() => page.mouse.click(600, 300));
        res.check(`${name}: a click ${chromeOS ? 'renews the field once' : 'leaves the focused field alone'}`, n === times && await at() === 'overlayInput', `focus events=${r(n)}`);
        n = await renewed(() => js(page, "window.dispatchEvent(new Event('focus'))"));
        res.check(`${name}: the window's focus ${chromeOS ? 'renews it' : 'leaves it alone'}`, n === times, `focus events=${r(n)}`);
        await js(page, "window.__dispatch('compositionstart', ''); window.__dispatch('compositionupdate', 'fir')");
        n = await renewed(() => page.mouse.click(600, 300));
        res.check(`${name}: not while text is being composed`, n === 0, `focus events=${r(n)}`);
        await js(page, "window.__dispatch('compositionend', '')");
        await sleep(50);
        await js(page, 'document.activeElement.blur(); window.__sent.length = 0');
        await page.keyboard.press('a');
        const sent = await js(page, "window.__sent.filter((m) => m.startsWith('kd,')).join(' ')");
        res.check(`${name}: a key with nothing focused is sent and takes the field back`, await at() === 'overlayInput' && sent === 'kd,97', `active=${r(await at())} sent=${r(sent)}`);
    } finally {
        await browser.close();
    }
}

test('ime_composition', async () => {
    const res = new Checks('ime-client');
    const served = await serveTypeScript(REPO);
    try {
        const { url } = served;
        await runSoftChord(res, url);
        await runAnchor(res, url);
        await runFieldFocus(res, url, true);
        await runFieldFocus(res, url, false);
        await runAssist(res, url, 'webkit');
        await runAssist(res, url, 'chromium');
        await runBranch(res, url, 'linux-ibus', null, null, [IBUS]);
        await runBranch(res, url, 'win-ibus', 'Windows', WIN_UA, [IBUS]);
        await runBranch(res, url, 'mac-ibus', 'MacIntel', MAC_UA, [IBUS]);
        await runBranch(res, url, 'linux-cdp', null, null, [CDP, { ...CDP, name: 'two cdp syllables stay single' }]);
        await runBranch(res, url, 'win-cdp', 'Windows', WIN_UA, [CDP]);
        // WebKit (the Safari stand-in) commits a composition as textInput
        // before compositionend, the cdp anatomy; the ibus anatomy is the
        // reversed order a platform IME may deliver. Real macOS/iOS Safari
        // stays uncovered.
        await runBranch(res, url, 'webkit-textinput-first', null, null, [CDP], 'webkit');
        await runBranch(res, url, 'webkit-textinput-after', null, null, [IBUS], 'webkit');
        // Older Gecko builds dispatch no textInput at all; the handler asks
        // the engine which event carries the commit, so both anatomies must
        // land here.
        await runBranch(res, url, 'firefox-ibus', null, null, [IBUS], 'firefox');
        await runBranch(res, url, 'firefox-cdp', null, null, [CDP], 'firefox');
    } finally {
        await served.close();
    }
    res.finish();
});
