/**
 * Filesystem blob path confinement.
 *
 * When USE_FILESYSTEM_BLOBS=1 the lake stores a file path in a VARCHAR column.
 * Uploads, downloads and deletes must stay inside BLOBS_PATH. Stored paths
 * that resolve outside that directory are refused so a writer cannot PATCH a
 * column to an arbitrary file and then read or unlink it.
 */
import path from 'path';

function httpError(statusCode, message) {
    return Object.assign(new Error(message), { statusCode });
}

export function blobsRoot(blobsPath = process.env.BLOBS_PATH || './data/blobs') {
    return path.resolve(blobsPath);
}

/**
 * True when `candidate` resolves to `root` or a path strictly inside it.
 */
export function isInsideBlobsRoot(candidate, blobsPath) {
    if (candidate == null || candidate === '') return false;
    const root = blobsRoot(blobsPath);
    const resolved = path.resolve(String(candidate));
    return resolved === root || resolved.startsWith(root + path.sep);
}

/**
 * Sanitize a blob record id for use as a filename. Rejects `.` / `..` and
 * empty ids so path.join cannot walk out of BLOBS_PATH.
 */
export function blobFileName(idValue) {
    const raw = String(idValue ?? '');
    if (!raw || raw === '.' || raw === '..') {
        throw httpError(400, 'Invalid blob id');
    }
    const safeId = raw.replace(/[^a-zA-Z0-9\-_.]/g, '_');
    if (!safeId || safeId === '.' || safeId === '..') {
        throw httpError(400, 'Invalid blob id');
    }
    return safeId;
}

/** Absolute path for a new blob file, guaranteed to sit inside BLOBS_PATH. */
export function blobUploadPath(idValue, blobsPath) {
    const root = blobsRoot(blobsPath);
    const filePath = path.resolve(root, blobFileName(idValue));
    if (!isInsideBlobsRoot(filePath, blobsPath) || filePath === root) {
        throw httpError(400, 'Invalid blob id');
    }
    return filePath;
}

/**
 * Resolve a stored blob path for read/delete. Throws 404 (without echoing the
 * path) when the value is empty or escapes BLOBS_PATH.
 */
export function resolveStoredBlobPath(storedPath, blobsPath) {
    if (storedPath == null || storedPath === '') {
        throw httpError(404, 'BLOB path is empty (no file stored for this record)');
    }
    const resolved = path.resolve(String(storedPath));
    if (!isInsideBlobsRoot(resolved, blobsPath)) {
        throw httpError(404, 'BLOB file not found');
    }
    return resolved;
}
