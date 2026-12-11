/**
 * © Copyright IBM Corp. 2016, 2017 All Rights Reserved
 *   Project name: JSONata
 *   This project is licensed under the MIT License, see LICENSE
 *
 * Tests for the deterministic, resumable batch evaluation module.
 */

"use strict";

var jsonata = require("../src/jsonata");
var batch = require("../src/batch");
var chai = require("chai");
var chaiAsPromised = require("chai-as-promised");
chai.use(chaiAsPromised);
var expect = chai.expect;
var fs = require("fs");
var os = require("os");
var path = require("path");

describe("batch evaluation", function() {
    var docs = [
        {id: 3, region: "west", amount: 10},
        {id: 1, region: "east"},
        {id: 2, region: "west", amount: 5},
        {id: 4, amount: 7},
        {id: 5, region: "east", amount: 2, boom: true}
    ];

    it("produces results equivalent to independent cold compilations", async function() {
        var job = batch.createBatchJob("boom ? $error(\"x\") : amount", {
            documents: docs
        });
        var out = await job.run();
        for(var ii = 0; ii < docs.length; ii++) {
            var cold;
            try {
                cold = await jsonata("boom ? $error(\"x\") : amount").evaluate(docs[ii]);
            } catch(err) {
                expect(out.errors[ii]).to.not.equal(null);
                expect(out.errors[ii].code).to.equal(err.code);
                continue;
            }
            expect(out.results[ii]).to.equal(cold);
        }
        expect(out.errorCount).to.equal(1);
        expect(out.errors[4].code).to.equal("D3137");
        expect(out.errors[4].message).to.be.a("string");
    });

    it("keeps fixed slots for missing values", async function() {
        var out = await batch.createBatchJob("amount", {documents: docs}).run();
        expect(out.results).to.have.length(docs.length);
        expect(out.results[0]).to.equal(10);
        expect(out.results[1]).to.equal(undefined);
        expect(out.results[3]).to.equal(7);
        var missing = out.entries
            .filter(function(entry) { return entry.missing; })
            .map(function(entry) { return entry.index; });
        expect(missing).to.deep.equal([1]);
    });

    it("sorts numerically with stable tie-breaking, never as strings", async function() {
        var data = [{k: 2}, {k: 10}, {k: 2}, {}, {k: "x"}, {k: 1}];
        var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
        expect(out.entries.map(function(e) { return e.index; }))
            .to.deep.equal([5, 0, 2, 1, 4, 3]);
        expect(out.entries[out.entries.length - 1].sortMissing).to.equal(true);
    });

    it("sorts descending while keeping missing values last", async function() {
        var data = [{k: 2}, {k: 10}, {k: 2}, {}, {k: "x"}, {k: 1}];
        var out = await batch.createBatchJob("k", {
            documents: data, sort: "k", descending: true
        }).run();
        // descending reverses the whole key order (string before numbers),
        // but the missing slot is always anchored last
        expect(out.entries.map(function(e) { return e.index; }))
            .to.deep.equal([4, 1, 0, 2, 5, 3]);
        expect(out.entries[out.entries.length - 1].sortMissing).to.equal(true);
    });

    it("groups deterministically with a trailing missing group", async function() {
        var out = await batch.createBatchJob("amount", {
            documents: docs, group: "region", sort: "id"
        }).run();
        expect(out.groupOrder).to.deep.equal(["east", "west", null]);
        var missingGroup = out.groups[out.groups.length - 1];
        expect(missingGroup.missing).to.equal(true);
        expect(missingGroup.indexes).to.deep.equal([3]);
        var east = out.groups[0];
        expect(east.indexes).to.deep.equal([1, 4]);
        expect(east.results[0]).to.equal(undefined);
    });

    it("is deterministic across repeated output calls", async function() {
        var job = batch.createBatchJob("amount", {documents: docs, sort: "id"});
        var first = await job.run();
        expect(JSON.stringify(first)).to.equal(JSON.stringify(job.result()));
    });

    it("completes an empty snapshot", async function() {
        var out = await batch.createBatchJob("x", {documents: []}).run();
        expect(out.status).to.equal(batch.STATUS.COMPLETED);
        expect(out.processed).to.equal(0);
        expect(out.entries).to.have.length(0);
    });

    it("supports a lazy loader-based snapshot", async function() {
        var out = await batch.createBatchJob("amount", {
            documents: {
                size: docs.length,
                loader: async function(index) { return docs[index]; }
            },
            fingerprint: false
        }).run();
        var direct = await batch.createBatchJob("amount", {documents: docs}).run();
        expect(JSON.stringify(out.results)).to.equal(JSON.stringify(direct.results));
    });

    describe("cancellation and resumption", function() {
        it("cancels before run and resumes from the checkpoint", async function() {
            var job = batch.createBatchJob("amount", {documents: docs, flushEvery: 1});
            job.cancel();
            var first = await job.run();
            expect(first.status).to.equal(batch.STATUS.CANCELLED);
            expect(first.processed).to.equal(0);
            var second = await job.run();
            expect(second.status).to.equal(batch.STATUS.COMPLETED);
            expect(second.processed).to.equal(docs.length);
        });

        it("resumes mid-flight without recomputing finished slots", async function() {
            var data = Array.from({length: 40}, function(_, i) { return {v: i}; });
            var release;
            var gate = new Promise(function(resolve) { release = resolve; });
            var calls = 0;
            var loader = async function(index) {
                calls++;
                if(calls === 10) {
                    await gate;
                }
                return data[index];
            };
            var job = batch.createBatchJob("v", {
                documents: {size: data.length, loader: loader},
                flushEvery: 1,
                fingerprint: false
            });
            var controller = new AbortController();
            var running = job.run(controller.signal);
            await new Promise(function(resolve) { setTimeout(resolve, 30); });
            var before = job.processed();
            controller.abort();
            release();
            var cancelled = await running;
            expect(cancelled.status).to.equal(batch.STATUS.CANCELLED);
            expect(cancelled.processed).to.be.at.least(9);
            expect(cancelled.processed).to.be.below(data.length);
            var loaderCallsAfterFirstPass = calls;
            var completed = await job.run();
            expect(completed.status).to.equal(batch.STATUS.COMPLETED);
            expect(completed.processed).to.equal(data.length);
            expect(completed.results[0]).to.equal(0);
            expect(completed.results[39]).to.equal(39);
            // resumed run must not re-fetch documents already checkpointed
            expect(calls).to.be.below(loaderCallsAfterFirstPass + data.length);
            expect(before).to.be.at.least(0);
        });

        it("rejects a second concurrent run", async function() {
            var job = batch.createBatchJob("x", {
                documents: {size: 2, loader: function() { return new Promise(function() {}); }}
            });
            job.run();
            await expect(job.run()).to.be.rejected;
            job.cancel();
        });
    });

    describe("file checkpoints across restarts", function() {
        var file;
        beforeEach(function() {
            file = path.join(os.tmpdir(), "jsonata-batch-" + Date.now() + "-" +
                Math.floor(Math.random() * 1e6) + ".jsonl");
        });
        afterEach(function() {
            try {
                fs.unlinkSync(file);
            } catch(err) {
                // already removed
            }
        });

        it("restores and completes from a journaled checkpoint", async function() {
            var store1 = new batch.FileCheckpointStore(file);
            var first = batch.createBatchJob("amount", {
                documents: docs, checkpoint: {store: store1}, flushEvery: 2
            });
            first.cancel();
            var partial = await first.run();
            expect(partial.status).to.equal(batch.STATUS.CANCELLED);
            await store1.close();

            var store2 = new batch.FileCheckpointStore(file);
            var resumed = batch.createBatchJob("amount", {
                documents: docs, checkpoint: {store: store2}, flushEvery: 2
            });
            var output = await resumed.run();
            expect(output.status).to.equal(batch.STATUS.COMPLETED);
            expect(output.processed).to.equal(docs.length);
            var direct = await batch.createBatchJob("amount", {documents: docs}).run();
            expect(JSON.stringify(output.results)).to.equal(JSON.stringify(direct.results));
            await store2.close();
        });

        it("tolerates a truncated final journal line", async function() {
            var store = new batch.FileCheckpointStore(file);
            var job = batch.createBatchJob("amount", {
                documents: docs, checkpoint: {store: store}, flushEvery: 1
            });
            await job.run();
            await store.close();
            fs.appendFileSync(file, "{\"type\":\"entry\", truncated");
            var reopened = new batch.FileCheckpointStore(file);
            var state = await reopened.load();
            expect(state).to.not.equal(null);
            expect(state.size).to.equal(docs.length);
            await reopened.close();
        });

        it("detects a changed snapshot", async function() {
            var store1 = new batch.FileCheckpointStore(file);
            var job = batch.createBatchJob("amount", {
                documents: docs, checkpoint: {store: store1}, flushEvery: 2
            });
            job.cancel();
            await job.run();
            await store1.close();
            var mutated = docs.map(function(d) { return Object.assign({}, d); });
            mutated[0].amount = 99999;
            var store2 = new batch.FileCheckpointStore(file);
            var revived = batch.createBatchJob("amount", {
                documents: mutated, checkpoint: {store: store2}
            });
            await expect(revived.run()).to.be.rejectedWith("");
            try {
                await revived.run();
            } catch(err) {
                expect(err.code).to.equal(batch.codes.SNAPSHOT_MISMATCH);
            }
            await store2.close();
        });
    });

    describe("binding lifecycle", function() {
        it("recomputes every slot after assign changes a binding", async function() {
            var job = batch.createBatchJob("amount + $add", {
                documents: docs, bindings: {add: 1}
            });
            await job.run();
            job.assign("add", 100);
            var out = await job.run();
            for(var ii = 0; ii < docs.length; ii++) {
                var cold = await jsonata("amount + $add").evaluate(docs[ii], {add: 100});
                expect(out.results[ii]).to.equal(cold);
            }
        });

        it("supports registerFunction with a JSONata signature", async function() {
            var job = batch.createBatchJob("$double(amount)", {documents: docs});
            job.registerFunction("double", function(v) { return v * 2; }, "<n:n>");
            var out = await job.run();
            expect(out.results[0]).to.equal(20);
        });

        it("rejects restart with changed bindings", async function() {
            var file = path.join(os.tmpdir(), "jsonata-bind-" + Date.now() + ".jsonl");
            var store1 = new batch.FileCheckpointStore(file);
            var first = batch.createBatchJob("amount + $add", {
                documents: docs, bindings: {add: 1}, checkpoint: {store: store1}
            });
            await first.run();
            await store1.close();
            var store2 = new batch.FileCheckpointStore(file);
            var revived = batch.createBatchJob("amount + $add", {
                documents: docs, bindings: {add: 2}, checkpoint: {store: store2}
            });
            try {
                await revived.run();
                expect.fail("should have rejected");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
            await store2.close();
            fs.unlinkSync(file);
        });
    });

    describe("error handling", function() {
        it("records per-document errors and continues by default", async function() {
            var out = await batch.createBatchJob('1 + "x"', {documents: docs}).run();
            expect(out.errorCount).to.equal(docs.length);
            for(var ii = 0; ii < docs.length; ii++) {
                expect(out.errors[ii].code).to.equal("T2002");
                expect(out.errors[ii]).to.have.property("message");
            }
        });

        it("halts at the first error when requested", async function() {
            var data = [{v: 1}, {boom: true}, {v: 3}];
            var out = await batch.createBatchJob("boom ? $error(\"x\") : v", {
                documents: data, haltOnError: true
            }).run();
            expect(out.status).to.equal(batch.STATUS.FAILED);
            expect(out.processed).to.equal(2);
        });
    });

    describe("argument validation", function() {
        it("rejects invalid configuration", function() {
            expect(function() { batch.createBatchJob("x", {}); }).to.throw();
            expect(function() { batch.createBatchJob({}, {documents: []}); }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], group: 5});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], flushEvery: 0});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], signal: {}});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], checkpoint: {}});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], checkpoint: {store: {}}});
            }).to.throw();
        });

        it("rejects invalid job-level mutations", function() {
            var job = batch.createBatchJob("x", {documents: []});
            expect(function() { job.assign("", 1); }).to.throw();
            expect(function() { job.registerFunction("f", 42); }).to.throw();
        });

        it("rejects an invalid per-run signal", async function() {
            var job = batch.createBatchJob("x", {documents: []});
            var threw = false;
            try {
                await job.run({});
            } catch(err) {
                threw = true;
                expect(err.code).to.equal("S0202");
            }
            expect(threw).to.equal(true);
        });
    });
});
