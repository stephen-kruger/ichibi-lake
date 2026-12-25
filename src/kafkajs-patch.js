/**
 * Stops kafkajs (2.2.4, the last release) from busy-looping while idle.
 * Import it wherever kafkajs is imported.
 *
 * RequestQueue.scheduleCheckPendingRequests() re-arms its timer even when no
 * request is pending. Its delay is `throttledUntil - Date.now()`, which is
 * negative unless the broker is throttling us, so Node clamps it to 1 ms (and
 * emits TimeoutNegativeWarning): every broker connection then wakes the event
 * loop up to 1000 times a second for as long as it is open.
 *
 * The timer only exists to send queued requests later, so arm it only when
 * something is queued. push() and checkPendingRequests() call this method
 * again whenever that changes.
 */
import RequestQueue from 'kafkajs/src/network/requestQueue/index.js';

const PATCHED = Symbol.for('ichibi-lake.kafkajs.idleTimerPatch');
const proto = RequestQueue.prototype;

if (typeof proto.scheduleCheckPendingRequests !== 'function') {
    console.warn('[Kafka] kafkajs internals changed: idle timer patch not applied (src/kafkajs-patch.js).');
} else if (!proto[PATCHED]) {
    const schedule = proto.scheduleCheckPendingRequests;
    proto.scheduleCheckPendingRequests = function scheduleCheckPendingRequests() {
        if (this.pending.length > 0) schedule.call(this);
    };
    proto[PATCHED] = true;
}
