/**
 * © Copyright IBM Corp. 2016, 2017 All Rights Reserved
 *   Project name: JSONata
 *   This project is licensed under the MIT License, see LICENSE
 */

/**
 * @module batch
 * @description Deterministic, resumable batch (report) evaluation.
 *
 * A compiled JSONata expression is evaluated once per input document.  The
 * documents are processed in input order and every document keeps a fixed
 * slot in the result arrays, so missing values and evaluation errors never
 * move when a run is cancelled and resumed.
 */

var batch = (function() {
    'use strict';

    var jsonata = require('./jsonata');
    var utils = require('./utils');

    var BATCH_VERSION = 1;

    /**
 * Stable status codes for a batch job
 */
    var STATUS = Object.freeze({
        PENDING: 'pending',
        RUNNING: 'running',
        CANCELLED: 'cancelled',
        COMPLETED: 'completed',
        FAILED: 'failed'
    });

    /**
     * Error codes used by the batch module.  Per-document evaluation errors are
     * not re-coded: the original JSONata error (S/T/D-codes) is preserved.
     */
    var BATCH_ERROR_CODES = Object.freeze({
        INVALID_ARGUMENT: 'S0202',
        INVALID_CHECKPOINT: 'B1001',
        SNAPSHOT_MISMATCH: 'B1002',
        JOB_ABORTED: 'B1003',
        BINDINGS_MISMATCH: 'B1004',
        JOB_NOT_RUNNABLE: 'B1005'
    });

    /**
     * Create an error object in the same shape as the core engine errors
     * @param {string} code - error code
     * @param {*} value - offending value / details
     * @returns {Object} the error
     */
    function batchError(code, value) {
        return {
            code: code,
            stack: (new Error()).stack,
            value: value
        };
    }

    // TextEncoder is a global in every runtime this module targets (the same
    // baseline that provides AbortController and WeakSet); a single shared
    // encoder converts each value to its UTF-8 bytes without pulling Buffer
    // into browser bundles.
    var textEncoder = new TextEncoder();

    /**
     * Incremental FNV-1a (32 bit) hash fed with UTF-8 bytes.  Used to fingerprint
     * the input snapshot; it is O(total bytes) and allocates no per-document
     * buffers beyond the encoding of one value at a time.
     * @param {number} hash - running hash
     * @param {string} text - text to fold in
     * @returns {number} updated hash
     */
    function foldText(hash, text) {
        var bytes = textEncoder.encode(String(text));
        for(var ii = 0; ii < bytes.length; ii++) {
            hash ^= bytes[ii];
            // hash * 16777619, expressed as shifts to keep it to 32 bits
            hash = (hash + ((hash << 1) + (hash << 4) + (hash << 7) +
                (hash << 8) + (hash << 24))) >>> 0;
        }
        return hash >>> 0;
    }

    /**
     * Fingerprint one document value.  A visited set guards against cyclic
     * structures so the snapshot hash terminates on any JSON-like input.
     * @param {number} hash - running hash
     * @param {*} value - document
     * @param {WeakSet} [seen] - objects already visited on this branch
     * @returns {number} updated hash
     */
    function foldValue(hash, value, seen) {
        if(typeof value === 'undefined') {
            return foldText(hash, 'u:');
        }
        if(value === null) {
            return foldText(hash, 'z:');
        }
        var type = typeof value;
        if(type === 'number') {
            return foldText(hash, 'n:' + String(value));
        }
        if(type === 'string') {
            return foldText(hash, 's:' + value);
        }
        if(type === 'boolean') {
            return foldText(hash, 'b:' + (value ? '1' : '0'));
        }
        if(typeof seen === 'undefined') {
            seen = new WeakSet();
        }
        if(seen.has(value)) {
            return foldText(hash, '<cycle>');
        }
        seen.add(value);
        // objects and arrays: keys are folded in sorted order so the fingerprint
        // depends on content, not on the (in any case insertion-ordered) layout
        var keys = Object.keys(value).sort();
        hash = foldText(hash, Array.isArray(value) ? 'a[' : 'o{');
        for(var ii = 0; ii < keys.length; ii++) {
            hash = foldText(hash, 'k:' + keys[ii]);
            hash = foldValue(hash, value[keys[ii]], seen);
        }
        seen.delete(value);
        return foldText(hash, Array.isArray(value) ? ']' : '}');
    }

    /**
     * A value is "missing" for sorting purposes when it cannot take part in a
     * numeric ordering: undefined, null or NaN.
     * @param {*} value - sort key
     * @returns {boolean} true if the value is missing
     */
    function isMissingSortValue(value) {
        return typeof value === 'undefined' || value === null ||
            (typeof value === 'number' && Number.isNaN(value));
    }

    /**
     * Total-order comparator for group/sort keys.  Numbers order before strings
     * (numeric ordering, never lexicographic on numbers), booleans and other
     * values follow deterministically, and missing values are always last.
     * Ties are broken by the document index, which makes every sort stable.
     * @param {*} a - first key
     * @param {*} b - second key
     * @param {number} indexA - document index of a
     * @param {number} indexB - document index of b
     * @param {boolean} descending - reverse the key ordering
     * @returns {number} negative, zero or positive
     */
    function compareKeys(a, b, indexA, indexB, descending) {
        var missingA = isMissingSortValue(a);
        var missingB = isMissingSortValue(b);
        if(missingA && missingB) {
            return indexA - indexB;
        }
        if(missingA) {
            return 1; // missing always sorts last, even when descending
        }
        if(missingB) {
            return -1;
        }
        var comp;
        var typeA = typeof a;
        var typeB = typeof b;
        if(typeA === 'number' && typeB === 'number') {
            comp = a < b ? -1 : (a > b ? 1 : 0);
        } else if(typeA === 'string' && typeB === 'string') {
            comp = a < b ? -1 : (a > b ? 1 : 0);
        } else if(typeA === 'boolean' && typeB === 'boolean') {
            comp = (a === b) ? 0 : (a ? 1 : -1);
        } else if(typeA === typeB) {
            // arrays / objects: compare a canonical text form
            var textA = safeStringify(a);
            var textB = safeStringify(b);
            comp = textA < textB ? -1 : (textA > textB ? 1 : 0);
        } else {
            // deterministic cross-type ordering: number, string, boolean, object
            comp = typeRank(typeA) - typeRank(typeB);
        }
        if(comp === 0) {
            return indexA - indexB;
        }
        return descending ? -comp : comp;
    }

    /**
     * Rank a JS type for the cross-type fallback of {@link compareKeys}
     * @param {string} type - typeof result
     * @returns {number} rank
     */
    function typeRank(type) {
        switch(type) {
            case 'number': return 0;
            case 'string': return 1;
            case 'boolean': return 2;
            default: return 3;
        }
    }

    /**
     * JSON.stringify that cannot throw (cycles become a stable placeholder)
     * @param {*} value - value to stringify
     * @returns {string} canonical text
     */
    function safeStringify(value) {
        var seen = new WeakSet();
        return JSON.stringify(value, function(key, item) {
            if(item !== null && typeof item === 'object') {
                if(seen.has(item)) {
                    return '[Circular]';
                }
                seen.add(item);
            }
            return item;
        });
    }

    /**
     * Reduce an error to its JSON-safe, message-populated form.  All enumerable
     * own properties (code, position, token, value, ...) are retained so the
     * persisted error stays compatible with the core error types.
     * @param {Object} err - the thrown error
     * @returns {Object} a serializable copy
     */
    function serializeError(err) {
        var copy = {code: err && err.code ? err.code : 'B1006'};
        var names = Object.getOwnPropertyNames(err);
        for(var ii = 0; ii < names.length; ii++) {
            var name = names[ii];
            if(name === 'stack') {
                continue; // stacks are not stable across processes
            }
            var value = err[name];
            if(value === undefined || value === null ||
                typeof value === 'string' || typeof value === 'number' ||
                typeof value === 'boolean') {
                copy[name] = value;
            } else {
                copy[name] = safeStringify(value);
            }
        }
        if(typeof copy.message === 'undefined' && typeof err.message === 'string') {
            copy.message = err.message;
        }
        return copy;
    }

    /**
     * In-memory checkpoint store.  Holds the whole checkpoint in a plain object;
     * cancellation resumes within the same process without any I/O.
     * @constructor
     */
    function MemoryCheckpointStore() {
        var checkpoint = null;
        return {
            load: async function() {
                if(checkpoint === null) {
                    return null;
                }
                // reassemble a full copy so the job's in-place updates cannot
                // mutate the durable snapshot between flushes
                var merged = {};
                var names = Object.keys(checkpoint.header);
                for(var ii = 0; ii < names.length; ii++) {
                    merged[names[ii]] = checkpoint.header[names[ii]];
                }
                merged.entries = checkpoint.entries.slice();
                merged.pendingEntries = [];
                return merged;
            },
            save: async function(state) {
                checkpoint = {
                    header: stripEntries(state),
                    entries: state.entries.slice()
                };
            },
            close: async function() {
                checkpoint = null;
            }
        };
    }

    /**
     * File-backed checkpoint store using an append-only JSONL journal with an
     * atomic header.  Each line is one self-contained record, so a process killed
     * mid-write only loses the final, partial line; everything before it remains
     * a valid checkpoint.
     * @param {string} filename - journal path
     * @param {Object} [fsModule] - injectable filesystem module (defaults to
     *   Node's built-in `fs`); mainly used to exercise I/O error handling
     * @constructor
     */
    function FileCheckpointStore(filename, fsModule) {
        var fs = fsModule || require('fs');
        var fsp = fs.promises;
        var stream = null;
        var headerWritten = false;
        var persistedIndexes = Object.create(null);

        /**
         * Open (or create) the journal for appending
         * @returns {Promise} resolves when open
         */
        async function open() {
            if(stream === null) {
                stream = fs.createWriteStream(filename, {flags: 'a'});
                await new Promise(function(resolve, reject) {
                    stream.once('open', resolve);
                    stream.once('error', reject);
                });
            }
        }

        /**
         * Append one record as a single JSON line
         * @param {Object} record - journal record
         * @returns {Promise} resolves when flushed
         */
        async function append(record) {
            await open();
            await new Promise(function(resolve, reject) {
                stream.write(JSON.stringify(record) + '\n', function(err) {
                    if(err) {
                        reject(err);
                    } else {
                        resolve();
                    }
                });
            });
        }

        return {
            load: async function() {
                var text;
                try {
                    text = await fsp.readFile(filename, 'utf8');
                } catch(err) {
                    if(err.code === 'ENOENT') {
                        return null;
                    }
                    throw err;
                }
                var lines = text.split('\n');
                var state = null;
                for(var ii = 0; ii < lines.length; ii++) {
                    var line = lines[ii];
                    if(line === '') {
                        continue;
                    }
                    var record;
                    try {
                        record = JSON.parse(line);
                    } catch(err) {
                        // truncated final record from a hard kill: stop replaying
                        break;
                    }
                    if(record.type === 'header') {
                        state = record.state;
                        if(!state || state.version !== BATCH_VERSION) {
                            throw batchError(BATCH_ERROR_CODES.INVALID_CHECKPOINT, filename);
                        }
                        // a header written by stripEntries has no entries table
                        // (the entries follow as journal records); an entries
                        // field that is present but non-array is corruption
                        if(typeof state.entries !== 'undefined' &&
                            !Array.isArray(state.entries)) {
                            throw batchError(BATCH_ERROR_CODES.INVALID_CHECKPOINT, filename);
                        }
                        state.entries = [];
                    } else if(record.type === 'entry' && state !== null) {
                        state.entries[record.index] = record.entry;
                    } else if(record.type === 'finish' && state !== null) {
                        state.status = record.status;
                        state.updatedAt = record.at;
                    }
                }
                if(state === null) {
                    return null;
                }
                return state;
            },
            save: async function(state) {
                if(!headerWritten) {
                    // a new header supersedes any previous journal content;
                    // close() always clears the stream first, so opening here
                    // starts from a clean handle
                    headerWritten = true;
                    persistedIndexes = Object.create(null);
                    await fsp.writeFile(filename, '');
                    await append({type: 'header', state: stripEntries(state)});
                }
                // journal every slot not yet persisted (or recomputed, e.g. after
                // a binding version bump); the store owns the dedup tracking
                for(var ii = 0; ii < state.entries.length; ii++) {
                    var entry = state.entries[ii];
                    if(typeof entry === 'undefined' || entry === null) {
                        continue;
                    }
                    var stamp = ii + ':' + entry.version;
                    if(persistedIndexes[ii] !== stamp) {
                        await append({type: 'entry', index: ii, entry: entry});
                        persistedIndexes[ii] = stamp;
                    }
                }
                await append({type: 'finish', status: state.status, at: state.updatedAt});
            },
            close: async function() {
                if(stream !== null) {
                    await new Promise(function(resolve) {
                        stream.end(resolve);
                    });
                    stream = null;
                }
                headerWritten = false;
                persistedIndexes = Object.create(null);
            }
        };
    }

    /**
     * Return a copy of a checkpoint state without the (journaled) entry array
     * @param {Object} state - checkpoint state
     * @returns {Object} header state
     */
    function stripEntries(state) {
        var header = {};
        var names = Object.keys(state);
        for(var ii = 0; ii < names.length; ii++) {
            if(names[ii] !== 'entries' && names[ii] !== 'pendingEntries') {
                header[names[ii]] = state[names[ii]];
            }
        }
        return header;
    }

    /**
     * Create a batch evaluation job.
     *
     * The expression (and optional group/sort expressions) are compiled once and
     * evaluated against each document.  Results are indexed by document index:
     * the output never depends on hash iteration order or string sorting.
     * @param {string|Object} expression - JSONata expression (string or compiled)
     * @param {Object} config - batch configuration
     * @param {Array|Object} config.documents - the document array, or
     *   `{loader: async function(index): *, size: number}` for lazy snapshots
     * @param {string} [config.group] - expression evaluated to a group key
     * @param {string} [config.sort] - expression evaluated to a numeric sort key
     * @param {boolean} [config.descending=false] - reverse the sort ordering
     * @param {Object} [config.bindings] - variable bindings, as per evaluate()
     * @param {Object} [config.checkpoint] - `{store}` persistence handle; defaults
     *   to an in-memory store
     * @param {number} [config.flushEvery=100] - entries between checkpoint flushes
     * @param {boolean} [config.fingerprint=true] - verify the snapshot on resume
     * @param {boolean} [config.haltOnError=false] - stop at the first document error
     * @param {AbortSignal} [config.signal] - cancellation signal
     * @returns {Object} the batch job handle
     */
    function createBatchJob(expression, config) {
        if(typeof config !== 'object' || config === null) {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'config');
        }
        var compiled = typeof expression === 'string' ? jsonata(expression) : expression;
        if(typeof compiled.evaluate !== 'function' || typeof compiled.assign !== 'function') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'expression');
        }
        var groupExpr = null;
        if(typeof config.group === 'string') {
            groupExpr = jsonata(config.group);
        } else if(typeof config.group !== 'undefined') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'group');
        }
        var sortExpr = null;
        if(typeof config.sort === 'string') {
            sortExpr = jsonata(config.sort);
        } else if(typeof config.sort !== 'undefined') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'sort');
        }

        var loader;
        var directAccess = false;
        var documents = null;
        var size;
        if(Array.isArray(config.documents)) {
            documents = config.documents;
            size = documents.length;
            directAccess = true;
            loader = async function(index) {
                return documents[index];
            };
        } else if(typeof config.documents === 'object' && config.documents !== null &&
            typeof config.documents.loader === 'function' &&
            typeof config.documents.size === 'number') {
            size = config.documents.size;
            loader = config.documents.loader;
        } else {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'documents');
        }
        if(size < 0 || Math.floor(size) !== size) {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'documents.size');
        }

        var flushEvery = typeof config.flushEvery === 'undefined' ? 100 : config.flushEvery;
        if(typeof flushEvery !== 'number' || flushEvery < 1) {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'flushEvery');
        }
        var fingerprintEnabled = typeof config.fingerprint === 'undefined' ?
            true : config.fingerprint;
        if(typeof fingerprintEnabled !== 'boolean') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'fingerprint');
        }
        var haltOnError = Boolean(config.haltOnError);
        var externalSignal = config.signal || null;
        if(externalSignal !== null && typeof externalSignal.aborted !== 'boolean') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'signal');
        }

        var store;
        if(typeof config.checkpoint === 'undefined') {
            store = new MemoryCheckpointStore();
        } else if(typeof config.checkpoint !== 'object' || config.checkpoint === null ||
            typeof config.checkpoint.store !== 'object' || config.checkpoint.store === null) {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'checkpoint.store');
        } else {
            store = config.checkpoint.store;
        }
        if(typeof store.load !== 'function' || typeof store.save !== 'function' ||
            typeof store.close !== 'function') {
            throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'checkpoint.store');
        }

        // bindings live on the compiled expression itself so they behave exactly
        // like assign()/registerFunction() on an independently compiled one
        var bindings = config.bindings || {};
        var bindingNames = Object.keys(bindings).sort();
        for(var bi = 0; bi < bindingNames.length; bi++) {
            compiled.assign(bindingNames[bi], bindings[bindingNames[bi]]);
        }
        var bindingVersion = 1;

        var state = null;
        var status = STATUS.PENDING;
        var running = false;
        var controller = null;
        var preAborted = false;

        // Parallel arrays, indexed by document index.  Holes mean "not evaluated".
        var results = new Array(size);
        var hasResults = new Array(size);
        var errors = new Array(size);
        var hasErrors = new Array(size);
        var groupKeys = new Array(size);
        var hasGroupKeys = new Array(size);
        var sortValues = new Array(size);
        var hasSortValues = new Array(size);
        var entryVersions = new Array(size);

        /**
         * Compute the fingerprint of the whole snapshot
         * @returns {Promise<number>} FNV-1a hash
         */
        // The fingerprint is computed at most once per job: the snapshot is
        // treated as immutable input, and re-hashing 25k documents on every
        // resume would dominate the runtime budget.
        var cachedFingerprint = null;

        /**
         * Compute the fingerprint of the whole snapshot.  Array snapshots are
         * read synchronously through their direct reference so the user-supplied
         * loader is only ever invoked by the evaluation loop itself.
         * @returns {Promise<number>} FNV-1a hash
         */
        async function fingerprintSnapshot() {
            if(cachedFingerprint !== null) {
                return cachedFingerprint;
            }
            var hash = 2166136261 >>> 0;
            for(var ii = 0; ii < size; ii++) {
                hash = foldText(hash, '#' + ii + '#');
                var doc = directAccess ? documents[ii] : await loader(ii);
                hash = foldValue(hash, doc);
            }
            cachedFingerprint = hash >>> 0;
            return cachedFingerprint;
        }

        /**
         * Capture which bindings exist and what their function arities are.
         * Plain values are captured directly; functions are described structurally
         * because they cannot be compared across processes.
         * @returns {Object} binding manifest
         */
        function bindingManifest() {
            var manifest = {};
            for(var ii = 0; ii < bindingNames.length; ii++) {
                var name = bindingNames[ii];
                var value = bindings[name];
                if(utils.isFunction(value)) {
                    manifest[name] = {
                        function: true,
                        arity: utils.getFunctionArity(value)
                    };
                } else {
                    manifest[name] = {function: false, value: value};
                }
            }
            return manifest;
        }

        /**
         * Build a fresh checkpoint header
         * @param {number} hash - snapshot fingerprint
         * @returns {Object} checkpoint state
         */
        function newCheckpoint(hash) {
            return {
                version: BATCH_VERSION,
                expression: typeof expression === 'string' ? expression : null,
                group: typeof config.group === 'string' ? config.group : null,
                sort: typeof config.sort === 'string' ? config.sort : null,
                size: size,
                hash: hash,
                fingerprint: fingerprintEnabled,
                bindingNames: bindingNames.slice(),
                bindingManifest: bindingManifest(),
                bindingVersion: bindingVersion,
                status: STATUS.RUNNING,
                createdAt: new Date().toISOString(),
                updatedAt: new Date().toISOString(),
                entries: [],
                pendingEntries: []
            };
        }

        /**
         * Adopt a persisted entry into the parallel arrays.  Explicit flags
         * distinguish an evaluated-but-undefined result / null error from a slot
         * that has never been evaluated.
         * @param {number} index - document index
         * @param {Object} entry - persisted entry
         */
        function adoptEntry(index, entry) {
            if(index < 0 || index >= size || typeof entry !== 'object' || entry === null) {
                throw batchError(BATCH_ERROR_CODES.INVALID_CHECKPOINT, index);
            }
            results[index] = entry.hasResult ? entry.result : undefined;
            hasResults[index] = Boolean(entry.hasResult);
            hasErrors[index] = Boolean(entry.hasError);
            errors[index] = entry.hasError ? entry.error : null;
            hasGroupKeys[index] = Boolean(entry.hasGroup);
            groupKeys[index] = entry.hasGroup ? entry.group : null;
            hasSortValues[index] = Boolean(entry.hasSort);
            sortValues[index] = entry.hasSort ? entry.sort : null;
            entryVersions[index] = entry.version;
        }

        /**
         * Validate a loaded checkpoint against the current job configuration
         * @param {Object} loaded - persisted state
         * @returns {Promise} resolves when the snapshot has been verified
         */
        async function validateCheckpoint(loaded) {
            if(typeof loaded !== 'object' || loaded === null ||
                loaded.version !== BATCH_VERSION ||
                typeof loaded.size !== 'number') {
                throw batchError(BATCH_ERROR_CODES.INVALID_CHECKPOINT, 'header');
            }
            if(loaded.expression !== (typeof expression === 'string' ? expression : null) ||
                loaded.group !== (typeof config.group === 'string' ? config.group : null) ||
                loaded.sort !== (typeof config.sort === 'string' ? config.sort : null)) {
                throw batchError(BATCH_ERROR_CODES.INVALID_CHECKPOINT, 'expression');
            }
            if(loaded.size !== size) {
                throw batchError(BATCH_ERROR_CODES.SNAPSHOT_MISMATCH, 'size');
            }
            var manifest = bindingManifest();
            var names = Object.keys(manifest).sort();
            if(names.length !== loaded.bindingNames.length ||
                names.some(function(name, idx) { return name !== loaded.bindingNames[idx]; })) {
                throw batchError(BATCH_ERROR_CODES.BINDINGS_MISMATCH, 'names');
            }
            for(var ii = 0; ii < names.length; ii++) {
                var name = names[ii];
                var current = manifest[name];
                var saved = loaded.bindingManifest[name];
                if(typeof saved !== 'object' || saved === null) {
                    throw batchError(BATCH_ERROR_CODES.BINDINGS_MISMATCH, name);
                }
                if(current.function !== saved.function) {
                    throw batchError(BATCH_ERROR_CODES.BINDINGS_MISMATCH, name);
                }
                if(current.function) {
                    if(current.arity !== saved.arity) {
                        throw batchError(BATCH_ERROR_CODES.BINDINGS_MISMATCH, name);
                    }
                } else if(!utils.isDeepEqual(current.value, saved.value)) {
                    throw batchError(BATCH_ERROR_CODES.BINDINGS_MISMATCH, name);
                }
            }
            if(fingerprintEnabled && loaded.fingerprint === true) {
                var hash = await fingerprintSnapshot();
                if(hash !== loaded.hash) {
                    throw batchError(BATCH_ERROR_CODES.SNAPSHOT_MISMATCH, 'hash');
                }
            }
        }

        /**
         * Load and adopt any existing checkpoint, invalidating entries that were
         * computed under an older binding version.
         * @returns {Promise} resolves once state is restored
         */
        async function restore() {
            var loaded = await store.load();
            var hash = fingerprintEnabled ? await fingerprintSnapshot() : 0;
            if(loaded === null) {
                state = newCheckpoint(hash);
                return;
            }
            await validateCheckpoint(loaded);
            state = loaded;
            state.pendingEntries = [];
            bindingVersion = Math.max(bindingVersion, loaded.bindingVersion || 1);
            state.bindingVersion = bindingVersion;
            // iterate the checkpoint table itself so out-of-bounds entries are
            // rejected by adoptEntry rather than silently ignored
            for(var ii = 0; ii < loaded.entries.length; ii++) {
                var entry = loaded.entries[ii];
                if(typeof entry === 'undefined' || entry === null) {
                    continue;
                }
                if(entry.version === bindingVersion) {
                    adoptEntry(ii, entry);
                }
                // stale entries (a binding changed since they were computed) are
                // simply left as holes and recomputed
            }
        }

        /**
         * Invalidate every evaluated slot.  Called when the binding version
         * advances so the next run recomputes documents under the new bindings,
         * while the output arrays keep their fixed length and slot positions.
         */
        function invalidateSlots() {
            for(var ii = 0; ii < size; ii++) {
                delete results[ii];
                delete hasResults[ii];
                delete errors[ii];
                delete hasErrors[ii];
                delete groupKeys[ii];
                delete hasGroupKeys[ii];
                delete sortValues[ii];
                delete hasSortValues[ii];
                delete entryVersions[ii];
            }
            if(state !== null) {
                state.entries = [];
                state.pendingEntries = [];
            }
            if(status === STATUS.COMPLETED || status === STATUS.FAILED) {
                status = STATUS.PENDING;
            }
        }

        /**
         * Persist any entries accumulated since the last flush
         * @param {string} newStatus - status to record in the journal
         * @returns {Promise} resolves when the checkpoint is durable
         */
        async function checkpoint(newStatus) {
            // merge this batch of entries into the checkpoint state so both the
            // memory and file stores retain every durable slot.  restore() and
            // newCheckpoint() always initialise pendingEntries as an array
            var pending = state.pendingEntries;
            for(var ii = 0; ii < pending.length; ii++) {
                state.entries[pending[ii].index] = pending[ii].entry;
            }
            state.pendingEntries = [];
            state.status = newStatus;
            state.bindingVersion = bindingVersion;
            state.updatedAt = new Date().toISOString();
            await store.save(state);
        }

        /**
         * Evaluate one document and record its fixed-slot outcome
         * @param {number} index - document index
         * @returns {Promise<boolean>} false if a halting error was recorded
         */
        async function processDocument(index) {
            var doc = await loader(index);
            var entry = {version: bindingVersion};
            try {
                var value = await compiled.evaluate(doc);
                // the evaluation succeeded even if its value is undefined; the
                // slot is occupied and `missing` only reflects the value itself
                entry.hasResult = true;
                entry.result = value;
                if(groupExpr !== null) {
                    var key = await groupExpr.evaluate(doc);
                    if(typeof key !== 'undefined') {
                        entry.hasGroup = true;
                        entry.group = String(key);
                    }
                }
                if(sortExpr !== null) {
                    var sortValue = await sortExpr.evaluate(doc);
                    if(typeof sortValue !== 'undefined') {
                        entry.hasSort = true;
                        entry.sort = sortValue;
                    }
                }
            } catch(err) {
                entry.hasError = true;
                entry.error = serializeError(err);
                errors[index] = entry.error;
                hasErrors[index] = true;
                hasResults[index] = false;
                hasGroupKeys[index] = false;
                hasSortValues[index] = false;
                entryVersions[index] = bindingVersion;
                state.pendingEntries.push({index: index, entry: entry});
                if(haltOnError) {
                    return false;
                }
                return true;
            }
            results[index] = entry.result;
            hasResults[index] = true;
            hasErrors[index] = false;
            errors[index] = null;
            hasGroupKeys[index] = Boolean(entry.hasGroup);
            groupKeys[index] = entry.hasGroup ? entry.group : null;
            hasSortValues[index] = Boolean(entry.hasSort);
            sortValues[index] = entry.hasSort ? entry.sort : null;
            entryVersions[index] = bindingVersion;
            state.pendingEntries.push({index: index, entry: entry});
            return true;
        }

        /**
         * Build the deterministic output structure from the parallel arrays
         * @returns {Object} grouped and ordered results
         */
        function buildOutput() {
            var ordered = [];
            for(var ii = 0; ii < size; ii++) {
                if(typeof entryVersions[ii] === 'number') {
                    ordered.push(ii);
                }
            }
            if(sortExpr !== null) {
                var descending = Boolean(config.descending);
                ordered.sort(function(a, b) {
                    return compareKeys(sortValues[a], sortValues[b], a, b, descending);
                });
            }

            // fixed-slot arrays: the index in these arrays is always the document
            // index; unevaluated slots stay as explicit `null` entries with a
            // matching presence flag on the entry objects
            var slotResults = new Array(size);
            var slotErrors = new Array(size);
            for(var si = 0; si < size; si++) {
                slotResults[si] = hasResults[si] ? results[si] : undefined;
                slotErrors[si] = hasErrors[si] ? errors[si] : null;
            }

            var entries = new Array(ordered.length);
            for(var oi = 0; oi < ordered.length; oi++) {
                var idx = ordered[oi];
                var item = {
                    index: idx,
                    result: hasResults[idx] ? results[idx] : undefined,
                    error: hasErrors[idx] ? errors[idx] : null,
                    // a slot is "missing" when it was evaluated and the value
                    // came back undefined; unprocessed slots never reach here
                    missing: hasResults[idx] && typeof results[idx] === 'undefined'
                };
                if(groupExpr !== null) {
                    item.group = hasGroupKeys[idx] ? groupKeys[idx] : null;
                    item.groupMissing = !hasGroupKeys[idx];
                }
                if(sortExpr !== null) {
                    item.sort = hasSortValues[idx] ? sortValues[idx] : null;
                    item.sortMissing = !hasSortValues[idx];
                }
                entries[oi] = item;
            }

            var output = {
                status: status,
                size: size,
                processed: ordered.length,
                entries: entries,
                results: slotResults,
                errors: slotErrors,
                cancelled: status === STATUS.CANCELLED,
                aborted: status === STATUS.CANCELLED,
                errorCount: countErrors()
            };

            if(groupExpr !== null) {
                var groups = Object.create(null);
                var groupOrder = [];
                for(var gi = 0; gi < ordered.length; gi++) {
                    var index = ordered[gi];
                    var present = hasGroupKeys[index];
                    var label = present ? groupKeys[index] : null;
                    var bucketKey = present ? label : '__missing__';
                    if(!Object.prototype.hasOwnProperty.call(groups, bucketKey)) {
                        var bucket = {
                            key: label,
                            missing: !present,
                            entries: [],
                            indexes: [],
                            results: [],
                            errors: []
                        };
                        groups[bucketKey] = bucket;
                        groupOrder.push(bucketKey);
                    }
                    var group = groups[bucketKey];
                    group.entries.push(entries[gi]);
                    group.indexes.push(index);
                    group.results.push(hasResults[index] ? results[index] : undefined);
                    group.errors.push(hasErrors[index] ? errors[index] : null);
                }
                // group keys are unique (the buckets are de-duplicated above),
                // so a plain lexicographic comparison is total; the synthetic
                // missing-group key is anchored last regardless of ordering
                groupOrder.sort(function(a, b) {
                    if(a === '__missing__') {
                        return 1;
                    }
                    if(b === '__missing__') {
                        return -1;
                    }
                    if(a < b) {
                        return -1;
                    }
                    return 1;
                });
                output.groupOrder = groupOrder.map(function(bucketKey) {
                    return bucketKey === '__missing__' ? null : bucketKey;
                });
                output.groups = groupOrder.map(function(bucketKey) {
                    return groups[bucketKey];
                });
            }
            return output;
        }

        var job = {
            /**
             * Run (or resume) the batch evaluation up to completion, cancellation
             * or a halting error.  Safe to call again after cancellation: already
             * evaluated documents are never recomputed.
             * @param {AbortSignal} [signal] - optional per-run cancellation signal;
             * when omitted the signal given to createBatchJob (if any) is used
             * @returns {Promise<Object>} the run summary and current output
             */
            run: async function(signal) {
                if(running) {
                    throw batchError(BATCH_ERROR_CODES.JOB_NOT_RUNNABLE, 'already running');
                }
                if(status === STATUS.COMPLETED) {
                    return buildOutput();
                }
                var runSignal = typeof signal === 'undefined' ? externalSignal : signal;
                if(runSignal !== null && runSignal !== undefined &&
                    (typeof runSignal !== 'object' ||
                        typeof runSignal.aborted !== 'boolean')) {
                    throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'signal');
                }
                running = true;
                controller = new AbortController();
                if(preAborted) {
                    controller.abort();
                }
                // a later run() is a fresh resume: only an explicit cancel()
                // (or this run's signal) should stop it
                preAborted = false;
                var onAbort = function() {
                    controller.abort();
                };
                if(runSignal !== null && typeof runSignal !== 'undefined') {
                    if(runSignal.aborted) {
                        controller.abort();
                    } else {
                        runSignal.addEventListener('abort', onAbort, {once: true});
                    }
                }
                try {
                    if(state === null) {
                        await restore();
                    }
                    status = STATUS.RUNNING;
                    var sinceFlush = 0;
                    var failed = false;
                    for(var ii = 0; ii < size; ii++) {
                        if(typeof entryVersions[ii] === 'number' &&
                            entryVersions[ii] === bindingVersion) {
                            continue; // restored from the checkpoint
                        }
                        if(controller.signal.aborted) {
                            break;
                        }
                        var keepGoing = await processDocument(ii);
                        sinceFlush++;
                        if(!keepGoing) {
                            failed = true;
                            break;
                        }
                        if(sinceFlush >= flushEvery) {
                            await checkpoint(STATUS.RUNNING);
                            sinceFlush = 0;
                        }
                        if(controller.signal.aborted) {
                            break;
                        }
                    }

                    if(failed) {
                        status = STATUS.FAILED;
                    } else if(controller.signal.aborted) {
                        status = STATUS.CANCELLED;
                    } else {
                        // the loop only exits early on failure or abort, so a
                        // full pass means every document was processed
                        status = STATUS.COMPLETED;
                    }
                    await checkpoint(status);
                    return buildOutput();
                } finally {
                    running = false;
                    if(runSignal !== null && typeof runSignal !== 'undefined') {
                        runSignal.removeEventListener('abort', onAbort);
                    }
                }
            },

            /**
             * Request cooperative cancellation.  The document currently being
             * evaluated finishes; no further documents are started.
             */
            cancel: function() {
                preAborted = true;
                if(controller !== null) {
                    controller.abort();
                }
            },

            /**
             * Bind (or rebind) a variable, exactly like Expression.assign.
             * Entries computed under an older binding version are recomputed on
             * the next run; existing checkpoint slots remain in place until then.
             * @param {string} name - variable name
             * @param {*} value - variable value
             */
            assign: function(name, value) {
                if(typeof name !== 'string' || name === '') {
                    throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'name');
                }
                compiled.assign(name, value);
                bindings[name] = value;
                if(bindingNames.indexOf(name) === -1) {
                    bindingNames.push(name);
                    bindingNames.sort();
                }
                bindingVersion++;
                if(state !== null) {
                    state.bindingVersion = bindingVersion;
                }
                invalidateSlots();
            },

            /**
             * Register a function, exactly like Expression.registerFunction
             * @param {string} name - function name
             * @param {Function} implementation - native implementation
             * @param {string} [signature] - JSONata signature
             */
            registerFunction: function(name, implementation, signature) {
                if(typeof name !== 'string' || name === '') {
                    throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'name');
                }
                if(typeof implementation !== 'function') {
                    throw batchError(BATCH_ERROR_CODES.INVALID_ARGUMENT, 'implementation');
                }
                compiled.registerFunction(name, implementation, signature);
                // keep the native implementation so the binding manifest can
                // describe its arity; the expression itself holds the wrapper
                bindings[name] = implementation;
                if(bindingNames.indexOf(name) === -1) {
                    bindingNames.push(name);
                    bindingNames.sort();
                }
                bindingVersion++;
                if(state !== null) {
                    state.bindingVersion = bindingVersion;
                }
                invalidateSlots();
            },

            /**
             * Snapshot the current output without changing the job state
             * @returns {Object} same structure as the run() resolution value
             */
            result: function() {
                return buildOutput();
            },

            /**
             * Current lifecycle status
             * @returns {string} one of the STATUS codes
             */
            getStatus: function() {
                return status;
            },

            /**
             * Number of documents evaluated under the current binding version
             * @returns {number} processed count
             */
            processed: function() {
                var count = 0;
                for(var ii = 0; ii < size; ii++) {
                    if(typeof entryVersions[ii] === 'number' &&
                        entryVersions[ii] === bindingVersion) {
                        count++;
                    }
                }
                return count;
            },

            /**
             * Release any resources held by the checkpoint store
             * @returns {Promise} resolves when closed
             */
            close: async function() {
                await store.close();
            }
        };

        /**
         * Count the recorded per-document errors
         * @returns {number} error count
         */
        function countErrors() {
            var count = 0;
            for(var ii = 0; ii < size; ii++) {
                if(hasErrors[ii]) {
                    count++;
                }
            }
            return count;
        }

        return job;
    }

    return {
        createBatchJob: createBatchJob,
        MemoryCheckpointStore: MemoryCheckpointStore,
        FileCheckpointStore: FileCheckpointStore,
        STATUS: STATUS,
        codes: BATCH_ERROR_CODES
    };
})();

module.exports = batch;
