// Type definitions for jsonata 2.2
// Project: https://github.com/jsonata-js/jsonata
// Definitions by: Nick <https://github.com/nick121212> and Michael M. Tiller <https://github.com/xogeny>

declare function jsonata(str: string, options?: jsonata.JsonataOptions): jsonata.Expression;
declare namespace jsonata {

  interface JsonataOptions {
    recover?: boolean;
    RegexEngine?: RegExpConstructor;
    timeout?: number;
    stack?: number;
    sequence?: number;
    inherited?: boolean;
  }

  interface ExprNode {
    type:
        | "binary"
        | "unary"
        | "function"
        | "partial"
        | "lambda"
        | "condition"
        | "transform"
        | "block"
        | "name"
        | "parent"
        | "string"
        | "number"
        | "value"
        | "wildcard"
        | "descendant"
        | "variable"
        | "regexp"
        | "operator"
        | "template"
        | "error";
    value?: any;
    position?: number;
    arguments?: ExprNode[];
    name?: string;
    procedure?: ExprNode;
    steps?: ExprNode[];
    expressions?: ExprNode[];
    stages?: ExprNode[];
    lhs?: ExprNode | ExprNode[] | [ExprNode, ExprNode][];
    rhs?: ExprNode;
    /**
     * for a template string: literal text (strings) and embedded expressions, in order;
     * the position of an embedded expression is that of its opening '{'
     */
    parts?: (string | { expression: ExprNode; position: number })[];
  }

  interface JsonataError extends Error {
    code: string;
    position: number;
    token: string;
  }

  interface Environment {
    bind(name: string | symbol, value: any): void;
    lookup(name: string | symbol): any;
    readonly timestamp: Date;
    readonly async: boolean;
  }

  interface Focus {
    readonly environment: Environment;
    readonly input: any;
  }

  interface Expression {
    evaluate(input: any, bindings?: Record<string, any>): Promise<any>;
    evaluate(input: any, bindings: Record<string, any> | undefined, callback: (err: JsonataError, resp: any) => void): void;
    assign(name: string, value: any): void;
    registerFunction(name: string, implementation: (this: Focus, ...args: any[]) => any, signature?: string): void;
    ast(): ExprNode;
  }

  /**
   * A lazy document snapshot: documents are fetched on demand by index rather
   * than held in an array.
   */
  interface DocumentLoader {
    size: number;
    loader(index: number): Promise<any> | any;
  }

  /**
   * Persistence handle for a batch job's checkpoint.  An in-memory store is
   * used by default; FileCheckpointStore writes an append-only JSONL journal
   * that survives process restarts.
   */
  interface CheckpointStore {
    load(): Promise<BatchCheckpointState | null>;
    save(state: BatchCheckpointState): Promise<void>;
    close(): Promise<void>;
  }

  /**
   * The serializable state of a batch checkpoint.
   */
  interface BatchCheckpointState {
    version: number;
    expression: string | null;
    group: string | null;
    sort: string | null;
    size: number;
    hash: number;
    fingerprint: boolean;
    bindingNames: string[];
    bindingManifest: Record<string, any>;
    bindingVersion: number;
    status: string;
    createdAt: string;
    updatedAt: string;
    entries: any[];
    pendingEntries?: any[];
  }

  /**
   * Options accepted by createBatchJob.
   */
  interface BatchOptions {
    documents: any[] | DocumentLoader;
    group?: string;
    sort?: string;
    descending?: boolean;
    bindings?: Record<string, any>;
    checkpoint?: { store: CheckpointStore };
    flushEvery?: number;
    fingerprint?: boolean;
    haltOnError?: boolean;
    signal?: AbortSignal;
  }

  /**
   * One evaluated document in batch output order.
   */
  interface BatchEntry {
    index: number;
    result: any;
    error: JsonataError | null;
    missing: boolean;
    group?: string | null;
    groupMissing?: boolean;
    sort?: any;
    sortMissing?: boolean;
  }

  /**
   * A group bucket; the missing group (the group key evaluated to undefined)
   * is reported last with `missing` set and a null `key`.
   */
  interface BatchGroup {
    key: string | null;
    missing: boolean;
    entries: BatchEntry[];
    indexes: number[];
    results: any[];
    errors: (JsonataError | null)[];
  }

  /**
   * The deterministic output of a batch run.  `results` and `errors` are
   * fixed-slot arrays indexed by document index; `entries` follows the sort
   * order and `groups` the deterministic group order.
   */
  interface BatchOutput {
    status: string;
    size: number;
    processed: number;
    entries: BatchEntry[];
    results: any[];
    errors: (JsonataError | null)[];
    cancelled: boolean;
    aborted: boolean;
    errorCount: number;
    groupOrder?: (string | null)[];
    groups?: BatchGroup[];
  }

  /**
   * A resumable batch evaluation job.
   */
  interface BatchJob {
    run(signal?: AbortSignal): Promise<BatchOutput>;
    cancel(): void;
    assign(name: string, value: any): void;
    registerFunction(name: string, implementation: (...args: any[]) => any, signature?: string): void;
    result(): BatchOutput;
    getStatus(): string;
    processed(): number;
    close(): Promise<void>;
  }

  /**
   * Compile an expression once and evaluate it deterministically across a
   * snapshot of documents, with stable grouping/sorting and resumable
   * checkpoints.
   */
  function createBatchJob(expression: string | Expression, config: BatchOptions): BatchJob;

  /**
   * In-memory checkpoint store (the default); resumes within one process.
   */
  class MemoryCheckpointStore implements CheckpointStore {
    load(): Promise<BatchCheckpointState | null>;
    save(state: BatchCheckpointState): Promise<void>;
    close(): Promise<void>;
  }

  /**
   * File-backed checkpoint store using an append-only JSONL journal.
   */
  class FileCheckpointStore implements CheckpointStore {
    constructor(filename: string, fsModule?: any);
    load(): Promise<BatchCheckpointState | null>;
    save(state: BatchCheckpointState): Promise<void>;
    close(): Promise<void>;
  }
}

export = jsonata;
