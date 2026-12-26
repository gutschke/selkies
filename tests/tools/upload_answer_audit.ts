/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
/**
 * What the page makes of the upload route's answers (`lib/upload-answer.ts`):
 * a refusal shows the server's reason and no JSON.
 *
 * Prints one PASS/FAIL line per check and exits non-zero if any failed.
 * @module
 */

import { refusalOf, type UploadAnswer } from '../../web/selkies-web-core/lib/upload-answer.ts';

let failed = 0;

/** Prints one check's line and counts a failure. */
function check(label: string, ok: boolean, detail: unknown = ''): void {
  if (!ok) failed++;
  console.log(`${ok ? 'PASS' : 'FAIL'}  [upload-answer] ${label}  ${String(detail)}`);
}

const json = (status: number, body: Record<string, unknown>): UploadAnswer => ({ status, body: JSON.stringify(body) });
const locked = "the virtual machine's session is locked";

check('a refusal is the server\'s reason alone', refusalOf(json(502, { message: locked, status: 'error' })) === locked);
check('one that gives none is its status', refusalOf({ status: 413, body: '<html>Too Large</html>' }) === 'the server answered 413');
check('and so is an answer that is no object', refusalOf({ status: 500, body: 'null' }) === 'the server answered 500');
check('a reason is shown up to a length', refusalOf(json(500, { message: 'x'.repeat(9000) })).length === 300);

process.exit(failed ? 1 : 0);
