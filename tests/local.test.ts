import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import fs from 'fs';
import http from 'http';
import os from 'os';
import path from 'path';
import type { AddressInfo } from 'net';
import { Level } from 'level';
// the adapter gets the express app from AdminForth core, which runs express 5
import express from 'express5';

const afLogger = vi.hoisted(() => ({ warn: vi.fn(), debug: vi.fn(), error: vi.fn(), info: vi.fn() }));
vi.mock('adminforth', () => ({ default: class {}, afLogger }));

const Adapter = (await import('../index.js')).default;

const DAY = 24 * 60 * 60 * 1000;
const PNG = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==', 'base64');

let adapter: any;
let folder: string;
let baseUrl: string;
let server: ReturnType<ReturnType<typeof express>['listen']>;
let scheduler: () => void;

beforeAll(async () => {
  // a hidden folder: files have to be served from it too
  folder = fs.mkdtempSync(path.join(os.tmpdir(), '.af-local-adapter-'));
  const app = express();
  (globalThis as any).adminforth = { express: { expressApp: app }, config: { baseUrl: '' } };
  vi.spyOn(globalThis, 'setInterval').mockImplementation(((callback: () => void) => {
    scheduler = callback;
    return 0;
  }) as any);
  adapter = new Adapter({ fileSystemFolder: folder, signingSecret: 'secret', mode: 'public' });
  await adapter.setupLifecycle('test');
  server = app.listen(0);
  await new Promise((resolve) => server.once('listening', resolve));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  server.close();
  await adapter.metadataDb.close();
  await adapter.candidatesForDeletionDb.close();
  fs.rmSync(folder, { recursive: true, force: true });
  vi.restoreAllMocks();
});

beforeEach(() => {
  afLogger.error.mockClear();
});

let keyCounter = 0;
const newKey = () => `photos/cat_${++keyCounter}.png`;

async function put(uploadUrl: string, body: Buffer, contentType = 'image/png') {
  const response = await fetch(`${baseUrl}${uploadUrl}`, { method: 'PUT', headers: { 'Content-Type': contentType }, body });
  return { status: response.status, text: await response.text() };
}

async function upload(key: string, contentLength?: number) {
  const { uploadUrl } = await adapter.getUploadSignedUrl(key, 'image/png', 600, contentLength);
  return put(uploadUrl, PNG);
}

const isCandidate = async (key: string) => (await adapter.candidatesForDeletionDb.get(key)) !== undefined;

describe('upload URL bound to the size', () => {
  it('accepts a file of exactly the signed size', async () => {
    expect(await upload(newKey(), PNG.length)).toEqual({ status: 200, text: 'File uploaded' });
  });

  it('rejects a bigger or a smaller file', async () => {
    const bigger = await adapter.getUploadSignedUrl(newKey(), 'image/png', 600, PNG.length);
    expect(await put(bigger.uploadUrl, Buffer.concat([PNG, Buffer.alloc(1000)]))).toEqual({ status: 400, text: 'Invalid content length' });

    const smaller = await adapter.getUploadSignedUrl(newKey(), 'image/png', 600, PNG.length);
    expect(await put(smaller.uploadUrl, PNG.subarray(0, 10))).toEqual({ status: 400, text: 'Invalid content length' });
  });

  it('rejects the URL when the size is removed from it', async () => {
    const { uploadUrl } = await adapter.getUploadSignedUrl(newKey(), 'image/png', 600, PNG.length);
    const withoutSize = uploadUrl.replace(/&?contentLength=\d+/, '');

    expect((await put(withoutSize, Buffer.alloc(5000))).status).toBe(403);
  });

  it('keeps URLs without a size working as before, for any size', async () => {
    expect((await upload(newKey())).status).toBe(200);
    expect((await upload(newKey(), null as any)).status).toBe(200);
  });

  it('still rejects another content type', async () => {
    const { uploadUrl } = await adapter.getUploadSignedUrl(newKey(), 'image/png', 600, PNG.length);

    expect(await put(uploadUrl, PNG, 'text/html')).toEqual({ status: 403, text: 'Invalid signature' });
  });
});

describe('file names', () => {
  it('stores and serves a key with spaces and non-ASCII characters under the same key', async () => {
    const key = 'photos/Мій звіт 1.png';
    expect(await upload(key, PNG.length)).toEqual({ status: 200, text: 'File uploaded' });

    expect(fs.existsSync(path.join(folder, key))).toBe(true);
    expect(await adapter.metadataDb.get(key)).toBeDefined();
    expect((await fetch(`${baseUrl}${await adapter.getDownloadUrl(key)}`)).status).toBe(200);
    expect(await adapter.getKeyAsDataURL(encodeURI(await adapter.getDownloadUrl(key)))).toMatch(/^data:image\/png/);
  });

  it.each(['50% off.png', 'q?.png', 'C# x.png', 'p%20q.png', 'a\\b.png'])('stores and serves %j under the same key', async (name) => {
    const key = `photos/${name}`;
    const dataUrl = `data:image/png;base64,${PNG.toString('base64')}`;
    adapter.options.mode = 'private';
    try {
      expect(await upload(key, PNG.length)).toEqual({ status: 200, text: 'File uploaded' });
      expect(fs.existsSync(path.join(folder, key))).toBe(true);
      for (const mode of ['private', 'public']) {
        adapter.options.mode = mode;
        const url = await adapter.getDownloadUrl(key);
        expect((await fetch(`${baseUrl}${url}`)).status).toBe(200);
        expect(await adapter.getKeyAsDataURL(url)).toBe(dataUrl);
        expect(await adapter.getKeyAsDataURL(key)).toBe(dataUrl);
      }
    } finally {
      adapter.options.mode = 'public';
    }
  });

  it('answers 500 for a name the disk can not store instead of crashing the process', async () => {
    expect(await upload(`photos/${'a'.repeat(300)}.png`, PNG.length)).toEqual({ status: 500, text: 'Could not write file: ENAMETOOLONG' });
  });
});

describe('interrupted upload', () => {
  it('leaves no partial file, so a retry with the same URL works', async () => {
    const key = newKey();
    const { uploadUrl } = await adapter.getUploadSignedUrl(key, 'image/png', 600, PNG.length);
    const request = http.request(`${baseUrl}${uploadUrl}`, { method: 'PUT', headers: { 'Content-Type': 'image/png', 'Content-Length': PNG.length } });
    request.on('error', () => {});
    request.write(PNG.subarray(0, 10));
    await vi.waitFor(() => expect(fs.statSync(path.join(folder, key)).size).toBe(10));
    request.destroy();

    await vi.waitFor(() => expect(fs.existsSync(path.join(folder, key))).toBe(false));
    expect(await put(uploadUrl, PNG)).toEqual({ status: 200, text: 'File uploaded' });
  });
});

describe('folder held by another process', () => {
  it('works again without a restart when the other process is gone, and a failed upload can be repeated', async () => {
    const stored = newKey();
    await upload(stored, PNG.length);
    await adapter.metadataDb.close();
    const otherProcess = new Level(path.join(folder, 'test', 'metadata'));
    await otherProcess.open();

    const { uploadUrl } = await adapter.getUploadSignedUrl(newKey(), 'image/png', 600, PNG.length);
    expect(await put(uploadUrl, PNG)).toEqual({ status: 500, text: 'Could not write metadata' });
    expect(await put(uploadUrl, PNG)).toEqual({ status: 500, text: 'Could not write metadata' });

    await otherProcess.close();
    const clock = vi.spyOn(Date, 'now').mockReturnValue(Date.now() + 6000);
    expect(await put(uploadUrl, PNG)).toEqual({ status: 200, text: 'File uploaded' });
    expect((await fetch(`${baseUrl}${await adapter.getDownloadUrl(stored)}`)).status).toBe(200);
    clock.mockRestore();
  });
});

describe('serving files', () => {
  it('sends nosniff with the stored content type on GET and HEAD', async () => {
    const key = newKey();
    await upload(key, PNG.length);

    for (const method of ['GET', 'HEAD']) {
      const response = await fetch(`${baseUrl}${await adapter.getDownloadUrl(key)}`, { method });
      expect(response.status).toBe(200);
      expect(response.headers.get('content-type')).toBe('image/png');
      expect(response.headers.get('x-content-type-options')).toBe('nosniff');
    }
  });

  it('does not put the key from the URL into the page, a link could run a script in the admin panel with it', async () => {
    const key = newKey();
    await upload(key, PNG.length);

    // the path leads to an existing file, but the key is not the one it was saved under
    const crafted = encodeURIComponent(`<img src=x onerror=alert(1)>/../${key}`);
    const response = await fetch(`${baseUrl}${adapter.expressBase}/${crafted}`);

    expect(response.status).toBe(404);
    expect(await response.text()).toBe('Metadata not found');
  });
});

describe('getKeyAsDataURL', () => {
  it('reads a plain key of a private storage and checks the signature of a URL', async () => {
    const key = newKey();
    await upload(key, PNG.length);
    const dataUrl = `data:image/png;base64,${PNG.toString('base64')}`;
    adapter.options.mode = 'private';
    try {
      const signedUrl = await adapter.getDownloadUrl(key);
      expect(await adapter.getKeyAsDataURL(key)).toBe(dataUrl);
      expect(await adapter.getKeyAsDataURL(signedUrl)).toBe(dataUrl);
      await expect(adapter.getKeyAsDataURL(signedUrl.split('?')[0])).rejects.toThrow('Missing signature');
    } finally {
      adapter.options.mode = 'public';
    }
  });
});

describe('cleanup marks', () => {
  it('marks a new upload and unmarks it when it is saved', async () => {
    const key = newKey();
    await upload(key, PNG.length);
    expect(await isCandidate(key)).toBe(true);

    await adapter.markKeyForNotDeletion(key);
    expect(await isCandidate(key)).toBe(false);

    await adapter.markKeyForDeletion(key);
    expect(Date.now() - Number(await adapter.candidatesForDeletionDb.get(key))).toBeLessThan(1000);
  });

  it('never marks a file uploaded before cleanupEnabled existed', async () => {
    const key = newKey();
    fs.mkdirSync(path.join(folder, 'photos'), { recursive: true });
    fs.writeFileSync(path.join(folder, key), PNG);
    await adapter.metadataDb.put(key, JSON.stringify({ contentType: 'image/png', createdAt: Date.now() - 30 * DAY, size: PNG.length }));

    await adapter.markKeyForDeletion(key);

    expect(await isCandidate(key)).toBe(false);
  });

  it('answers 200 even when the mark can not be stored, the file is already saved', async () => {
    vi.spyOn(adapter, 'markKeyForDeletion').mockRejectedValueOnce(new Error('db is broken'));

    expect((await upload(newKey(), PNG.length)).status).toBe(200);
    expect(afLogger.error).toHaveBeenCalledWith(expect.stringContaining('db is broken'));
  });
});

describe('deleteExpiredCandidates', () => {
  async function storedFile(markedAgo: number) {
    const key = newKey();
    await upload(key, PNG.length);
    await adapter.candidatesForDeletionDb.put(key, String(Date.now() - markedAgo));
    return key;
  }
  const state = async (key: string) => ({
    file: fs.existsSync(path.join(folder, key)),
    metadata: (await adapter.metadataDb.get(key)) !== undefined,
    candidate: await isCandidate(key),
  });

  it('deletes files marked more than 24h ago and keeps fresh ones', async () => {
    const expired = await storedFile(DAY + 1000);
    const fresh = await storedFile(1000);

    await adapter.deleteExpiredCandidates();

    expect(await state(expired)).toEqual({ file: false, metadata: false, candidate: false });
    expect(await state(fresh)).toEqual({ file: true, metadata: true, candidate: true });
  });

  it('keeps a file saved while the cleanup runs', async () => {
    const key = await storedFile(1000);
    const keys = await adapter.candidatesForDeletionDb.keys().all();
    vi.spyOn(adapter.candidatesForDeletionDb, 'keys').mockReturnValueOnce({ all: async () => keys } as any);
    await adapter.markKeyForNotDeletion(key);

    await adapter.deleteExpiredCandidates();

    expect(await state(key)).toEqual({ file: true, metadata: true, candidate: false });
  });

  it('drops the records of a file removed by hand and does not fail on the next run', async () => {
    const removed = await storedFile(DAY + 1000);
    fs.unlinkSync(path.join(folder, removed));

    await adapter.deleteExpiredCandidates();
    await adapter.deleteExpiredCandidates();

    expect(await state(removed)).toEqual({ file: false, metadata: false, candidate: false });
  });

  it('the scheduler only logs a failed run, so it can not crash the process', async () => {
    vi.spyOn(adapter, 'deleteExpiredCandidates').mockRejectedValueOnce(new Error('db is broken'));

    scheduler();
    await vi.waitFor(() => expect(afLogger.error).toHaveBeenCalledWith(expect.stringContaining('db is broken')));
  });
});
