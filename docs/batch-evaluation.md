---
id: batch-evaluation
title: Batch Evaluation
sidebar_label: Batch Evaluation
---

## Overview

The `batch` module evaluates one compiled JSONata expression across a snapshot
of many documents deterministically and resumably.  It is designed for report
and batch workloads where:

- results must keep a stable order and stable positions for missing values,
- a run may be cancelled and later resumed (even in a new process) without
  recomputing finished documents,
- changing a binding must not silently reuse stale results.

The core `evaluate`, `assign` and `registerFunction` APIs and all JSONata
error codes are unchanged; `batch` is an additive module
(`require('jsonata/src/batch')`).

```javascript
var batch = require('./src/batch');

var job = batch.createBatchJob('amount * 2', {
    documents: documents,
    group: 'region',
    sort: 'id'
});
var output = await job.run();
```

## Deterministic ordering

Documents are processed in input order and every document keeps a **fixed
slot** in `output.results` and `output.errors`, indexed by its original
document index.  Missing values (an evaluation that returns `undefined`) and
per-document errors therefore never move between runs.

Sorting uses a total-order comparator, never string sorting of numbers:

- numbers order numerically, before strings, then booleans and objects;
- equal keys break ties by document index, so every sort is stable;
- missing sort keys (`undefined`, `null` or `NaN`) are always last, including
  in descending order.

Group keys are emitted in a deterministic order, with the group whose key
evaluated to `undefined` reported last as the missing group.

## Output shape

- `results` / `errors`: fixed-slot arrays indexed by document index;
- `entries`: the evaluated documents in sort order, each carrying its `index`,
  `result`, `error`, a `missing` flag and (when configured) its `group`/`sort`
  key and missing-key flags;
- `groups` / `groupOrder`: the deterministic group buckets, including a
  trailing missing group;
- `status`, `processed`, `cancelled`, `aborted`, `errorCount`: run summary.

Per-document evaluation errors are captured, not re-coded: the original
JSONata error object (its `code`, `message`, `position`, `token`, ...) is
preserved in the corresponding `errors` slot.  By default evaluation continues
after an error; set `haltOnError: true` to stop at the first one.

## Cancellation and resumption

Cancellation is cooperative: the document currently being evaluated finishes,
then no further documents start.

```javascript
var controller = new AbortController();
var job = batch.createBatchJob(expression, {documents: docs, signal: controller.signal});
controller.abort();            // or call job.cancel()
var partial = await job.run(); // status === 'cancelled'
var final = await job.run();   // resumes; finished documents are not recomputed
```

A signal may also be passed per run: `job.run(signal)`, which lets a resumed
run use a fresh signal after a prior one was aborted.

## Checkpoints

A checkpoint records the snapshot fingerprint, the expression, the binding
manifest, a binding version and every durable per-document entry.

- `MemoryCheckpointStore` (the default) supports cancellation and resume within
  one process.
- `FileCheckpointStore` writes an append-only JSONL journal, so a new process
  can resume from the same snapshot and checkpoint.  A line torn by a hard
  kill is ignored; the preceding records remain valid.

On resume, the checkpoint is validated against the current job: a changed
snapshot raises `B1002`, a changed expression or corrupted checkpoint raises
`B1001`, and incompatible bindings raise `B1004`.  Fingerprinting can be
disabled with `fingerprint: false` (for example for lazily loaded snapshots).

## Binding lifecycle

`job.assign` and `job.registerFunction` mirror the expression-level methods.
Each change advances the binding version and invalidates the cached slots, so
the next run recomputes every document under the new bindings while the output
arrays keep their fixed length and slot positions.

## Lazy snapshots

Instead of an in-memory array, pass `{size, loader}` to fetch documents on
demand:

```javascript
var job = batch.createBatchJob(expression, {
    documents: {
        size: count,
        loader: async function(index) { return loadDocument(index); }
    },
    fingerprint: false
});
```
