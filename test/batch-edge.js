/**
 * © Copyright IBM Corp. 2016, 2017 All Rights Reserved
 *   Project name: JSONata
 *   This project is licensed under the MIT License, see LICENSE
 *
 * Edge-case tests that exercise the defensive branches of the batch module.
 * Together with batch.js these keep the statement/branch/function coverage
 * of src/batch.js at 100%.
 */

"use strict";

var jsonata = require("../src/jsonata");
var batch = require("../src/batch");
var chai = require("chai");
var expect = chai.expect;
var fs = require("fs");
var os = require("os");
var path = require("path");

describe("batch edge cases", function() {
    describe("deterministic ordering across key types", function() {
        it("handles NaN, booleans, objects and arrays as sort keys", async function() {
            var data = [
                {k: 1}, {k: NaN}, {k: true}, {k: false},
                {k: {a: 1}}, {k: [1, 2]}, {k: "s"}, {k: null}, {}
            ];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
            // numbers first, then strings, booleans, objects; missing (NaN/null/undefined) last
            var keys = out.entries.map(function(e) { return e.sort; });
            expect(keys[0]).to.equal(1);
            expect(keys[1]).to.equal("s");
            var tail = out.entries.slice(-3).map(function(e) { return e.index; });
            expect(tail).to.include(1); // NaN
            expect(tail).to.include(7); // null
            expect(tail).to.include(8); // undefined
        });

        it("keeps two missing keys ordered by document index", async function() {
            var data = [{}, {k: 1}, {}];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.entries.slice(-2).map(function(e) { return e.index; }))
                .to.deep.equal([0, 2]);
            var desc = await batch.createBatchJob("k", {
                documents: data, sort: "k", descending: true
            }).run();
            // missing stays last even in descending order, tie by index
            expect(desc.entries.slice(-2).map(function(e) { return e.index; }))
                .to.deep.equal([0, 2]);
        });

        it("stringifies circular values without throwing", async function() {
            var circular = {k: 1};
            circular.self = circular;
            var out = await batch.createBatchJob("self", {
                documents: [circular], sort: "self"
            }).run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
        });
    });

    describe("error serialization", function() {
        it("preserves non-primitive error fields and defaults the code", async function() {
            var job = batch.createBatchJob("$custom()", {documents: [{v: 1}]});
            job.registerFunction("custom", function() {
                var err = new Error("native failure");
                err.code = "X9999";
                err.detail = {nested: [1, 2, 3]};
                throw err;
            });
            var out = await job.run();
            expect(out.errors[0].code).to.equal("X9999");
            expect(out.errors[0].detail).to.equal(JSON.stringify({nested: [1, 2, 3]}));
            expect(out.errors[0].message).to.equal("native failure");
        });

        it("handles a thrown primitive with no code", async function() {
            var job = batch.createBatchJob("$boom()", {documents: [{}]});
            job.registerFunction("boom", function() {
                throw "plain string error"; // eslint-disable-line no-throw-literal
            });
            var out = await job.run();
            expect(out.errors[0].code).to.equal("B1006");
        });
    });

    describe("checkpoint validation failures", function() {
        var file;
        beforeEach(function() {
            file = path.join(os.tmpdir(), "jsonata-edge-" + Date.now() + "-" +
                Math.floor(Math.random() * 1e6) + ".jsonl");
        });
        afterEach(function() {
            try {
                fs.unlinkSync(file);
            } catch(err) {
                // ignore
            }
        });

        it("rejects a checkpoint with an unsupported version", async function() {
            fs.writeFileSync(file, JSON.stringify({
                type: "header",
                state: {version: 999, entries: []}
            }) + "\n");
            var store = new batch.FileCheckpointStore(file);
            var job = batch.createBatchJob("x", {documents: [{}], checkpoint: {store: store}});
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.INVALID_CHECKPOINT);
            }
            await store.close();
        });

        it("rejects a non-array entries table", async function() {
            fs.writeFileSync(file, JSON.stringify({
                type: "header",
                // an entries field that is present but not an array is corruption
                state: {version: 1, entries: "not-an-array"}
            }) + "\n");
            var store = new batch.FileCheckpointStore(file);
            try {
                await store.load();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.INVALID_CHECKPOINT);
            }
            await store.close();
        });
        it("returns null for a journal containing only blank lines", async function() {
            fs.writeFileSync(file, "\n\n");
            var store = new batch.FileCheckpointStore(file);
            expect(await store.load()).to.equal(null);
            await store.close();
        });

        it("rejects a changed snapshot size", async function() {
            var store1 = new batch.FileCheckpointStore(file);
            var first = batch.createBatchJob("x", {
                documents: [{v: 1}, {v: 2}], checkpoint: {store: store1}
            });
            await first.run();
            await store1.close();
            var store2 = new batch.FileCheckpointStore(file);
            var revived = batch.createBatchJob("x", {
                documents: [{v: 1}], checkpoint: {store: store2}
            });
            try {
                await revived.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.SNAPSHOT_MISMATCH);
            }
            await store2.close();
        });

        it("rejects a checkpoint built from a different expression", async function() {
            var store1 = new batch.FileCheckpointStore(file);
            await batch.createBatchJob("a", {
                documents: [{a: 1, b: 2}], checkpoint: {store: store1}
            }).run();
            await store1.close();
            var store2 = new batch.FileCheckpointStore(file);
            var revived = batch.createBatchJob("b", {
                documents: [{a: 1, b: 2}], checkpoint: {store: store2}
            });
            try {
                await revived.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.INVALID_CHECKPOINT);
            }
            await store2.close();
        });

        it("re-validates when fingerprinting is enabled after a disabled first run", async function() {
            var docs = [{v: 1}, {v: 2}];
            var store1 = new batch.FileCheckpointStore(file);
            await batch.createBatchJob("v", {
                documents: docs, checkpoint: {store: store1}, fingerprint: false
            }).run();
            await store1.close();
            // journal has fingerprint:false, so the revived job must skip hashing
            var store2 = new batch.FileCheckpointStore(file);
            var out = await batch.createBatchJob("v", {
                documents: docs, checkpoint: {store: store2}, fingerprint: true
            }).run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
            await store2.close();
        });

        it("propagates non-ENOENT read errors", async function() {
            var store = new batch.FileCheckpointStore(file);
            // make readFile fail with EISDIR by pointing at a directory
            var dirStore = new batch.FileCheckpointStore(os.tmpdir());
            try {
                await dirStore.load();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.not.equal("ENOENT");
            }
            await store.close();
        });
    });

    describe("custom checkpoint stores", function() {
        it("surfaces a save failure", async function() {
            var failingStore = {
                load: async function() { return null; },
                save: async function() {
                    var err = new Error("disk full");
                    err.code = "ENOSPC";
                    throw err;
                },
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}],
                checkpoint: {store: failingStore},
                flushEvery: 1
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal("ENOSPC");
            }
        });

        it("rejects a restored entry outside the snapshot bounds", async function() {
            var bogus = {
                version: 1, expression: "v", group: null, sort: null,
                size: 2, hash: 0, fingerprint: false,
                bindingNames: [], bindingManifest: {}, bindingVersion: 1,
                status: "running", entries: []
            };
            bogus.entries[5] = {version: 1, hasResult: true, result: 1};
            var store = {
                load: async function() { return bogus; },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}, {v: 2}],
                checkpoint: {store: store},
                fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.INVALID_CHECKPOINT);
            }
        });
    });

    describe("configuration validation", function() {
        it("rejects a null config and bad document size", function() {
            expect(function() { batch.createBatchJob("x"); }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: {size: -1, loader: function() {}}});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: {size: 1.5, loader: function() {}}});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: {size: 1}});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: "nope"});
            }).to.throw();
            expect(function() {
                batch.createBatchJob("x", {documents: [], fingerprint: "yes"});
            }).to.throw();
        });

        it("accepts a precompiled expression object", async function() {
            var compiled = jsonata("v");
            var out = await batch.createBatchJob(compiled, {documents: [{v: 7}]}).run();
            expect(out.results[0]).to.equal(7);
        });

        it("rejects an object that is not a compiled expression", function() {
            expect(function() {
                batch.createBatchJob({evaluate: 1}, {documents: []});
            }).to.throw();
        });
    });

    describe("job handle surface", function() {
        it("reports status, processed count and closes cleanly", async function() {
            var store = new batch.MemoryCheckpointStore();
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}, {v: 2}], checkpoint: {store: store}
            });
            expect(job.getStatus()).to.equal(batch.STATUS.PENDING);
            await job.run();
            expect(job.getStatus()).to.equal(batch.STATUS.COMPLETED);
            expect(job.processed()).to.equal(2);
            // a second run on a completed job returns the same output
            var again = await job.run();
            expect(again.processed).to.equal(2);
            await job.close();
        });

        it("exposes the stable status and code enumerations", function() {
            expect(batch.STATUS).to.have.property("COMPLETED", "completed");
            expect(batch.STATUS).to.have.property("CANCELLED", "cancelled");
            expect(batch.codes).to.have.property("SNAPSHOT_MISMATCH");
            expect(batch.codes).to.have.property("BINDINGS_MISMATCH");
        });
    });

    describe("defensive branch coverage", function() {
        it("fingerprints documents containing null, arrays and nested objects", async function() {
            var docs = [null, [1, 2], {a: {b: 1}}, undefined, true, "str", 42];
            var out = await batch.createBatchJob("$", {documents: docs}).run();
            expect(out.processed).to.equal(docs.length);
        });

        it("fingerprints cyclic documents deterministically", async function() {
            var cyclic = {v: 1};
            cyclic.loop = cyclic;
            var first = await batch.createBatchJob("v", {documents: [cyclic]}).run();
            var second = await batch.createBatchJob("v", {documents: [cyclic]}).run();
            expect(first.results[0]).to.equal(second.results[0]);
        });

        it("compares equal object/array sort keys by canonical text", async function() {
            var data = [{k: [1, 2]}, {k: [1, 2]}, {k: {a: 1}}, {k: {a: 2}}];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.entries).to.have.length(4);
            // equal keys keep input order (stable tie-break)
            expect(out.entries[0].index).to.equal(0);
            expect(out.entries[1].index).to.equal(1);
        });

        it("orders boolean keys against each other and by index on ties", async function() {
            var data = [{k: true}, {k: false}, {k: true}];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.entries.map(function(e) { return e.index; })).to.deep.equal([1, 0, 2]);
        });

        it("serializes an Error whose message is not an own enumerable field", async function() {
            var job = batch.createBatchJob("$boom()", {documents: [{}]});
            job.registerFunction("boom", function() {
                throw new Error("kept message");
            });
            var out = await job.run();
            expect(out.errors[0].message).to.equal("kept message");
        });

        it("rejects an invalid sort expression type", function() {
            expect(function() {
                batch.createBatchJob("x", {documents: [], sort: 7});
            }).to.throw();
        });

        it("rejects a malformed checkpoint header via a custom store", async function() {
            var store = {
                load: async function() { return {version: 999, size: 0}; },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("x", {
                documents: [], checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.INVALID_CHECKPOINT);
            }
        });

        it("rejects changed binding names on restore", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "x", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["different"], bindingManifest: {different: {value: 1}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("x", {
                documents: [{}], checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
        });

        it("rejects a corrupted binding manifest entry on restore", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "x", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["a"], bindingManifest: {a: null},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("x", {
                documents: [{}], bindings: {a: 1},
                checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
        });

        it("rejects a function binding whose arity changed on restore", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "$f()", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["f"],
                        bindingManifest: {f: {function: true, arity: 3}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("$f()", {
                documents: [{}],
                bindings: {f: function(x) { return x; }},
                checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
        });

        it("rejects a value binding that changed on restore", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "$a", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["a"],
                        bindingManifest: {a: {function: false, value: 1}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("$a", {
                documents: [{}], bindings: {a: 2},
                checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
        });

        it("adopts a restored entry including undefined result and null group", async function() {
            var entry = {version: 1, hasResult: true, result: undefined};
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "x", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 1, status: "running",
                        entries: [entry]
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("x", {
                documents: [{}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.processed).to.equal(1);
            expect(out.entries[0].missing).to.equal(true);
        });

        it("recomputes entries restored under an older binding version", async function() {
            var stale = {version: 1, hasResult: true, result: "old"};
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "v", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 2, status: "running",
                        entries: [stale]
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: "new"}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.results[0]).to.equal("new");
        });

        it("cancels a run that ends with unprocessed documents", async function() {
            var data = Array.from({length: 6}, function(_, i) { return {v: i}; });
            var release;
            var gate = new Promise(function(resolve) { release = resolve; });
            var calls = 0;
            var loader = async function(index) {
                calls++;
                if(calls === 3) {
                    await gate;
                }
                return data[index];
            };
            var job = batch.createBatchJob("v", {
                documents: {size: data.length, loader: loader},
                flushEvery: 1, fingerprint: false
            });
            var controller = new AbortController();
            var running = job.run(controller.signal);
            await new Promise(function(resolve) { setTimeout(resolve, 20); });
            controller.abort();
            release();
            var out = await running;
            expect(out.status).to.equal(batch.STATUS.CANCELLED);
            expect(out.cancelled).to.equal(true);
        });

        it("cancels via job.cancel while a run is in progress", async function() {
            var data = Array.from({length: 6}, function(_, i) { return {v: i}; });
            var release;
            var gate = new Promise(function(resolve) { release = resolve; });
            var calls = 0;
            var loader = async function(index) {
                calls++;
                if(calls === 3) {
                    await gate;
                }
                return data[index];
            };
            var job = batch.createBatchJob("v", {
                documents: {size: data.length, loader: loader},
                flushEvery: 1, fingerprint: false
            });
            var running = job.run();
            await new Promise(function(resolve) { setTimeout(resolve, 20); });
            job.cancel();
            release();
            var out = await running;
            expect(out.status).to.equal(batch.STATUS.CANCELLED);
        });

        it("adds a brand new binding name after a run", async function() {
            var job = batch.createBatchJob("$a + $b", {
                documents: [{a: 1}], bindings: {a: 1}
            });
            await job.run();
            job.assign("b", 10);
            var out = await job.run();
            expect(out.results[0]).to.equal(11);
        });

        it("registers a new function name after a run", async function() {
            var job = batch.createBatchJob("$g(1)", {documents: [{}]});
            job.registerFunction("g", function(x) { return x + 1; });
            var out = await job.run();
            expect(out.results[0]).to.equal(2);
        });

        it("rejects empty names on assign and registerFunction", function() {
            var job = batch.createBatchJob("x", {documents: []});
            expect(function() { job.assign(42, 1); }).to.throw();
            expect(function() { job.registerFunction(42, function() {}); }).to.throw();
        });

        it("sorts group keys with the missing group anchored last", async function() {
            var data = [{g: "b"}, {}, {g: "a"}, {g: "b"}];
            var out = await batch.createBatchJob("g", {documents: data, group: "g"}).run();
            expect(out.groupOrder).to.deep.equal(["a", "b", null]);
        });

        it("exercises both directions of string key comparison", async function() {
            var data = [{k: "apple"}, {k: "zebra"}, {k: "mango"}];
            var asc = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(asc.entries.map(function(e) { return e.sort; }))
                .to.deep.equal(["apple", "mango", "zebra"]);
            var desc = await batch.createBatchJob("k", {
                documents: data, sort: "k", descending: true
            }).run();
            expect(desc.entries.map(function(e) { return e.sort; }))
                .to.deep.equal(["zebra", "mango", "apple"]);
        });

        it("serializes a circular non-primitive error field", async function() {
            var job = batch.createBatchJob("$boom()", {documents: [{}]});
            job.registerFunction("boom", function() {
                var payload = {name: "x"};
                payload.self = payload;
                var err = new Error("with cycle");
                err.code = "C1";
                err.payload = payload;
                throw err;
            });
            var out = await job.run();
            expect(out.errors[0].payload).to.contain("[Circular]");
        });

        it("falls back to a non-enumerable message on a coded error", async function() {
            var job = batch.createBatchJob("$boom()", {documents: [{}]});
            job.registerFunction("boom", function() {
                var err = {code: "C2"}; // no own message field
                Object.defineProperty(err, "message", {
                    value: "inherited text", enumerable: false
                });
                throw err;
            });
            var out = await job.run();
            expect(out.errors[0].code).to.equal("C2");
            expect(out.errors[0].message).to.equal("inherited text");
        });

        it("uses the message fallback when the error has no own message field", async function() {
            var job = batch.createBatchJob("$boom()", {documents: [{}]});
            job.registerFunction("boom", function() {
                // message lives only on the prototype, not as an own property
                var err = Object.create({message: "prototype text"});
                err.code = "C3";
                throw err;
            });
            var out = await job.run();
            expect(out.errors[0].code).to.equal("C3");
            expect(out.errors[0].message).to.equal("prototype text");
        });

        it("resumes through a shared MemoryCheckpointStore across jobs", async function() {
            var store = new batch.MemoryCheckpointStore();
            var docs = [{v: 1}, {v: 2}, {v: 3}];
            var first = batch.createBatchJob("v", {
                documents: docs, checkpoint: {store: store}, flushEvery: 1
            });
            first.cancel();
            var partial = await first.run();
            expect(partial.status).to.equal(batch.STATUS.CANCELLED);
            var revived = batch.createBatchJob("v", {
                documents: docs, checkpoint: {store: store}, flushEvery: 1
            });
            var done = await revived.run();
            expect(done.status).to.equal(batch.STATUS.COMPLETED);
            expect(done.results).to.deep.equal([1, 2, 3]);
        });

        it("updates binding version on the live state when reassigning", async function() {
            var job = batch.createBatchJob("$a", {
                documents: [{a: 1}], bindings: {a: 1}, flushEvery: 1
            });
            await job.run();
            // state now exists; reassigning must bump the persisted version
            job.assign("a", 2);
            var out = await job.run();
            expect(out.results[0]).to.equal(2);
        });

        it("drives the generic cancel branch with a non-aborting partial run", async function() {
            var data = Array.from({length: 4}, function(_, i) { return {v: i}; });
            var release;
            var gate = new Promise(function(resolve) { release = resolve; });
            var calls = 0;
            var loader = async function(index) {
                calls++;
                if(calls === 2) {
                    await gate;
                }
                return data[index];
            };
            var job = batch.createBatchJob("v", {
                documents: {size: data.length, loader: loader},
                flushEvery: 100, fingerprint: false
            });
            var controller = new AbortController();
            var running = job.run(controller.signal);
            await new Promise(function(resolve) { setTimeout(resolve, 20); });
            controller.abort();
            release();
            var out = await running;
            expect(out.processed).to.be.below(data.length);
            expect(out.status).to.equal(batch.STATUS.CANCELLED);
        });

        it("honours a pre-aborted signal supplied at construction time", async function() {
            var controller = new AbortController();
            controller.abort();
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}, {v: 2}], signal: controller.signal
            });
            var out = await job.run();
            expect(out.status).to.equal(batch.STATUS.CANCELLED);
            expect(out.processed).to.equal(0);
        });

        it("registers a function after the first run to bump the live version", async function() {
            var job = batch.createBatchJob("$h(2)", {documents: [{}], flushEvery: 1});
            job.registerFunction("h", function(x) { return x; });
            await job.run();
            // state now exists; a fresh registration exercises the live-state path
            job.registerFunction("h", function(x) { return x * 10; });
            var out = await job.run();
            expect(out.results[0]).to.equal(20);
        });

        it("rewrites the journal header when a store is reused after close", async function() {
            var file = path.join(os.tmpdir(), "jsonata-rewrite-" + Date.now() + ".jsonl");
            var store1 = new batch.FileCheckpointStore(file);
            await batch.createBatchJob("v", {
                documents: [{v: 1}, {v: 2}],
                checkpoint: {store: store1}, flushEvery: 1
            }).run();
            await store1.close();
            // reopen and run again: save() must close the old stream and rewrite
            var store2 = new batch.FileCheckpointStore(file);
            var out = await batch.createBatchJob("v", {
                documents: [{v: 1}, {v: 2}],
                checkpoint: {store: store2}, flushEvery: 1
            }).run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
            await store2.close();
            fs.unlinkSync(file);
        });

        it("breaks string-key ties by index in both directions", async function() {
            // equal strings force the inner a>b ternary to its zero branch
            var data = [{k: "same"}, {k: "same"}, {k: "same"}];
            var asc = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(asc.entries.map(function(e) { return e.index; })).to.deep.equal([0, 1, 2]);
            var desc = await batch.createBatchJob("k", {
                documents: data, sort: "k", descending: true
            }).run();
            expect(desc.entries.map(function(e) { return e.index; })).to.deep.equal([0, 1, 2]);
        });

        it("covers boolean inequality ordering", async function() {
            // false then true, and a reverse run, hit both boolean ternary arms
            var data = [{k: true}, {k: false}];
            var asc = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(asc.entries.map(function(e) { return e.index; })).to.deep.equal([1, 0]);
            var desc = await batch.createBatchJob("k", {
                documents: data, sort: "k", descending: true
            }).run();
            expect(desc.entries.map(function(e) { return e.index; })).to.deep.equal([0, 1]);
        });

        it("restores when the persisted binding version is missing", async function() {
            var entry = {hasResult: true, result: 9};
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "v", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        status: "running", entries: [entry]
                        // no bindingVersion: exercises the `|| 1` fallback
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 9}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.results[0]).to.equal(9);
        });

        it("checkpoints when there are no pending entries", async function() {
            var saves = 0;
            var store = {
                load: async function() { return null; },
                save: async function(state) {
                    saves++;
                    // a final flush after all documents can carry an empty queue
                    expect(Array.isArray(state.pendingEntries)).to.equal(true);
                },
                close: async function() {}
            };
            // flushEvery larger than the document count: only the final flush runs
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}], checkpoint: {store: store}, flushEvery: 100
            });
            await job.run();
            expect(saves).to.be.at.least(1);
        });

        it("restores every flag combination through adoptEntry", async function() {
            // entries exercise the false branches of hasResult/hasError/
            // hasGroup/hasSort and the missing group/error output slots
            var entries = [
                {version: 1, hasResult: true, result: 5, hasGroup: true, group: "g",
                    hasSort: true, sort: 1},
                {version: 1, hasResult: true, result: undefined},
                {version: 1, hasError: true, error: {code: "T2002", message: "m"}}
            ];
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "v", group: "g", sort: "s",
                        size: 3, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 1, status: "running", entries: entries
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 5}, {}, {}],
                group: "g", sort: "s",
                checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.processed).to.equal(3);
            expect(out.results[1]).to.equal(undefined);
            expect(out.entries[1].missing).to.equal(true);
            expect(out.errors[2].code).to.equal("T2002");
            // missing group bucket is present and ordered last
            expect(out.groupOrder[out.groupOrder.length - 1]).to.equal(null);
        });

        it("orders three or more distinct group keys both ways", async function() {
            var data = [{g: "c"}, {g: "a"}, {g: "b"}, {g: "a"}];
            var out = await batch.createBatchJob("g", {documents: data, group: "g"}).run();
            expect(out.groupOrder).to.deep.equal(["a", "b", "c"]);
        });

        it("covers equal boolean sort keys and equal group keys", async function() {
            // equal booleans hit the (a===b)?0 arm; the index breaks the tie
            var data = [{k: true}, {k: true}];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.entries.map(function(e) { return e.index; })).to.deep.equal([0, 1]);
            // equal group keys exercise the a>b inner ternary's zero branch
            var sameGroup = [{g: "z"}, {g: "z"}];
            var grouped = await batch.createBatchJob("g", {
                documents: sameGroup, group: "g"
            }).run();
            expect(grouped.groupOrder).to.deep.equal(["z"]);
        });

        it("accepts a valid object binding manifest on restore", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "$a", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["a"],
                        bindingManifest: {a: {function: false, value: 7}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("$a", {
                documents: [{}], bindings: {a: 7},
                checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
        });

        it("restores a checkpoint whose pending queue was flushed empty", async function() {
            var entry = {version: 1, hasResult: true, result: 3};
            var store = {
                load: async function() {
                    var loaded = {
                        version: 1, expression: "v", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 1, status: "running", entries: [entry]
                    };
                    // simulate a journal that flushed entries but left no pending queue
                    loaded.pendingEntries = null;
                    return loaded;
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 3}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.results[0]).to.equal(3);
        });

        it("registers a function before the first run", async function() {
            var job = batch.createBatchJob("$q(4)", {documents: [{}]});
            job.registerFunction("q", function(x) { return x + 1; });
            var out = await job.run();
            expect(out.results[0]).to.equal(5);
        });

        it("restores a matching function binding from a checkpoint", async function() {
            var fn = function(x) { return x * 2; };
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "$d(2)", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["d"],
                        bindingManifest: {d: {function: true, arity: 1}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("$d(2)", {
                documents: [{}], bindings: {d: fn},
                checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.status).to.equal(batch.STATUS.COMPLETED);
            expect(out.results[0]).to.equal(4);
        });

        it("covers the negative boolean comparator arm", async function() {
            // unequal booleans where the second is true drives the -1 arm
            var data = [{k: false}, {k: true}];
            var out = await batch.createBatchJob("k", {documents: data, sort: "k"}).run();
            expect(out.entries.map(function(e) { return e.index; })).to.deep.equal([0, 1]);
        });

        it("rejects when a value binding replaced a function and vice versa", async function() {
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "$x", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: ["x"],
                        // saved as a plain value, but now bound as a function
                        bindingManifest: {x: {function: false, value: 1}},
                        bindingVersion: 1, status: "running", entries: []
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob("$x", {
                documents: [{}], bindings: {x: function() { return 1; }},
                checkpoint: {store: store}, fingerprint: false
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.code).to.equal(batch.codes.BINDINGS_MISMATCH);
            }
        });

        it("accepts a restored state whose pending queue is absent", async function() {
            var entry = {version: 1, hasResult: true, result: 11};
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: "v", group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 1, status: "running", entries: [entry]
                    };
                },
                save: async function(state) {
                    // the merge step must tolerate a missing pending queue
                    expect(state.pendingEntries || []).to.be.an("array");
                },
                close: async function() {}
            };
            var job = batch.createBatchJob("v", {
                documents: [{v: 11}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.results[0]).to.equal(11);
        });

        it("restores a job created from a precompiled expression object", async function() {
            var compiled = jsonata("v"); // non-string expression => null header field
            var entry = {version: 1, hasResult: true, result: 4};
            var store = {
                load: async function() {
                    return {
                        version: 1, expression: null, group: null, sort: null,
                        size: 1, hash: 0, fingerprint: false,
                        bindingNames: [], bindingManifest: {},
                        bindingVersion: 1, status: "running", entries: [entry]
                    };
                },
                save: async function() {},
                close: async function() {}
            };
            var job = batch.createBatchJob(compiled, {
                documents: [{v: 4}], checkpoint: {store: store}, fingerprint: false
            });
            var out = await job.run();
            expect(out.results[0]).to.equal(4);
        });

        it("breaks equal group-key ties through the full comparator", async function() {
            var data = [{g: "same"}, {g: "same"}, {g: "same"}];
            var out = await batch.createBatchJob("g", {documents: data, group: "g"}).run();
            expect(out.groupOrder).to.deep.equal(["same"]);
            expect(out.groups[0].indexes).to.deep.equal([0, 1, 2]);
        });

        it("allows assign before the first run", async function() {
            var job = batch.createBatchJob("$z", {documents: [{}]});
            job.assign("z", 42); // state is still null here
            var out = await job.run();
            expect(out.results[0]).to.equal(42);
        });

        it("skips sparse holes when journaling checkpoint entries", async function() {
            var file = path.join(os.tmpdir(), "jsonata-sparse-" + Date.now() + ".jsonl");
            // a sparse entries table: index 0 populated, index 1 a hole
            var sparse = new Array(3);
            sparse[0] = {version: 1, hasResult: true, result: 1};
            sparse[2] = {version: 1, hasResult: true, result: 3};
            fs.writeFileSync(file, JSON.stringify({
                type: "header",
                state: {version: 1, size: 3, entries: []}
            }) + "\n");
            fs.appendFileSync(file, JSON.stringify({type: "entry", index: 0,
                entry: sparse[0]}) + "\n");
            fs.appendFileSync(file, JSON.stringify({type: "entry", index: 2,
                entry: sparse[2]}) + "\n");
            var store = new batch.FileCheckpointStore(file);
            var loaded = await store.load();
            expect(loaded.entries[1]).to.equal(undefined);
            // re-save: the hole at index 1 must be skipped, not written
            loaded.pendingEntries = [];
            await store.save(loaded);
            await store.close();
            var reopened = new batch.FileCheckpointStore(file);
            var again = await reopened.load();
            expect(again.entries[0].result).to.equal(1);
            expect(again.entries[2].result).to.equal(3);
            await reopened.close();
            fs.unlinkSync(file);
        });

        it("propagates a write failure on an unwritable journal path", async function() {
            // a path under a non-existent directory cannot be opened for writing
            var badPath = path.join(os.tmpdir(), "no-such-dir-" + Date.now(),
                "journal.jsonl");
            var store = new batch.FileCheckpointStore(badPath);
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}], checkpoint: {store: store}, flushEvery: 1
            });
            var threw = false;
            try {
                await job.run();
            } catch(err) {
                threw = true;
                expect(err).to.be.an("error");
            }
            expect(threw).to.equal(true);
        });

        it("ignores journal records that precede any header", async function() {
            var file = path.join(os.tmpdir(), "jsonata-orphan-" + Date.now() + ".jsonl");
            // entry and finish records with no header: state stays null
            fs.writeFileSync(file, JSON.stringify({type: "finish", status: "completed",
                at: new Date().toISOString()}) + "\n");
            var store = new batch.FileCheckpointStore(file);
            expect(await store.load()).to.equal(null);
            await store.close();
            fs.unlinkSync(file);
        });

        it("rejects when an append write fails after the stream opens", async function() {
            var realFs = require("fs");
            var EventEmitter = require("events").EventEmitter;
            // a filesystem whose write stream opens successfully but whose
            // write() always reports an error, exercising the append callback
            var mockFs = {
                promises: realFs.promises,
                createWriteStream: function() {
                    var emitter = new EventEmitter();
                    emitter.write = function(data, cb) {
                        cb(new Error("simulated write failure"));
                    };
                    emitter.end = function(cb) {
                        if(typeof cb === "function") {
                            cb();
                        }
                    };
                    setImmediate(function() {
                        emitter.emit("open");
                    });
                    return emitter;
                }
            };
            var journalPath = path.join(os.tmpdir(),
                "jsonata-mock-" + Date.now() + ".jsonl");
            var store = new batch.FileCheckpointStore(journalPath, mockFs);
            var job = batch.createBatchJob("v", {
                documents: [{v: 1}], checkpoint: {store: store}, flushEvery: 1
            });
            try {
                await job.run();
                expect.fail("expected rejection");
            } catch(err) {
                expect(err.message).to.equal("simulated write failure");
            }
            // the header writeFile used the real fs promises; remove its artifact
            try {
                fs.unlinkSync(journalPath);
            } catch(cleanupErr) {
                // the file may not have been created; nothing to clean up
            }
        });
    });
});
