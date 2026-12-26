/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */
/**
 * What the upload route answers where it does not take a file
 * (`crates/selkies/src/files/upload.rs`), as the user is to read it.
 * @module
 */
import { fields, stringOr } from './narrow.ts';

/** An answer of the route, or of a proxy before it. */
export interface UploadAnswer {
    /** The HTTP status. */
    status: number;
    /** The body. */
    body: string;
}

/** The most of a reason that is shown. */
const REASON_CHARS = 300;

/**
 * The fields of an answer that is the server's own.
 * @param answer The answer.
 * @returns Them, none where a proxy answered with a page of its own.
 */
function said({ body }: UploadAnswer): Record<string, unknown> {
    try {
        return fields(JSON.parse(body));
    } catch {
        return {};
    }
}

/**
 * Why an upload was refused, for the user: the server's reason alone.
 * @param answer The refusal.
 * @returns The reason, or the status of an answer that gives none.
 */
export function refusalOf(answer: UploadAnswer): string {
    return stringOr(said(answer).message)?.slice(0, REASON_CHARS) || `the server answered ${answer.status}`;
}
