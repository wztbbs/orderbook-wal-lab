# orderbook-wal-lab

A single-node, multi-market limit order book matching engine in Go, with a RocksDB-backed Write-Ahead Log (WAL) for durability and crash recovery, a SQLite order store that projects the matching event stream into queryable tables, and an LLM-powered order query agent that answers natural-language questions about order state.

This is a lab/experimental project: the matching engine is fully functional and the order-query agent works end to end, while parts of the WAL layer are still a work in progress (see [WAL status](#wal-current-status)).

Key characteristics:

- **Disruptor-style ring buffer** per market — lock-free MPSC producers, single consumer goroutine per order book.
- **WAL-before-matching** — every command is persisted via group commit before it is matched.
- **Zero-allocation hot path** — `sync.Pool` for orders/commands/logs, arena-based pooled skiplist for price levels.
- **Snapshots + WAL replay** — point-in-time snapshots with CRC32 checksums, followed by WAL replay from the last snapshotted sequence.
- Rich order types: limit, market, IOC, FOK, post-only, and iceberg orders.
- **Event-sourced order store** — the matching event stream is consumed into SQLite: an `order_events` fact table plus an `orders` state projection, preloaded on restart.
- **AI order query agent** — a ReAct-style agent that answers fuzzy questions like *"why wasn't my 3pm order fully filled?"* by planning and executing tool calls against the order store.

## Build & Test

```bash
# grocksdb requires the RocksDB C++ library (e.g. `brew install rocksdb` on macOS)
go build ./...
go test ./matching/... ./persistence/...

# Benchmarks (matching, WAL, LLRB-vs-skiplist comparisons; behind the `bench` build tag)
go test -tags bench -bench=. -benchmem ./matching/...
```

To run the AI order query agent, configure the LLM backend (Alibaba Cloud Bailian, DashScope OpenAI-compatible mode) via environment variables:

```bash
export BAILIAN_API_KEY=sk-...
# see agents/llm.go for the full set of environment variables
```

## Project Structure

```text
orderbook-wal-lab/
├── main.go                      # Demo entry: engine + WAL wiring, create market, graceful shutdown
├── go.mod / go.sum
├── common/
│   ├── models.go                # Order struct (intrusive list pointers, iceberg fields), InputEvent,
│   │                            #   DepthChange, version constants, HA state scaffolding (unused)
│   ├── error.go                 # Sentinel errors: ErrWALShutdown, ErrWALTimeout, ErrShutdown, ...
│   └── logger.go                # Global slog JSON logger
├── matching/
│   ├── engine.go                # MatchingEngine: market registry (sync.Map), command routing,
│   │                            #   PlaceOrder/AmendOrder/CancelOrder API, snapshot/restore, Shutdown
│   ├── enginemanager.go         # EngineManager stub (placeholder)
│   ├── disruptor.go             # Generic lock-free MPSC RingBuffer[T]: CAS Claim/Commit,
│   │                            #   published[] slot visibility, single consumer loop, graceful drain
│   ├── orderbook.go             # OrderBook actor: bid/ask queues, state machine, per-book SeqID,
│   │                            #   WAL batching, matching handlers, iceberg replenish, snapshots
│   ├── queue.go                 # One side of the book: skiplist-indexed price levels,
│   │                            #   FIFO doubly-linked order list per price
│   ├── helper.go                # Depth-change projection from logs
│   ├── snapshot.go              # Snapshot file format: segments, footer layout, CRC32
│   ├── protocol/
│   │   ├── command.go           # Command envelope (MarketID/SeqID/Type/Payload), command types
│   │   ├── types.go             # Side, OrderType, LogType, RejectReason, depth/stats responses
│   │   └── serializer.go        # Serializer interface, sonic-backed JSON implementation
│   ├── structure/
│   │   ├── pooled_skiplist.go   # Arena-backed pooled skiplist (price index used by the book)
│   │   └── llrb_tree.go         # Arena-backed LLRB tree (benchmark alternative, not wired in)
│   └── *_test.go                # Order book / iceberg / engine tests and benchmarks
├── orderlog/
│   ├── log.go                   # PublishLog interface, OrderBookLog events (open/match/cancel/...),
│   │                            #   object pools, event constructors
│   ├── memory.go                # MemoryPublishLog sink (testing)
│   └── discard.go               # DiscardPublishLog sink (benchmarks)
├── persistence/
│   ├── wal.go                   # WALEngine (RocksDB): AppendBatch + group-commit goroutine,
│   │                            #   WALRecord, replay helpers
│   ├── order_store.go           # OrderStore (SQLite): implements PublishLog, builds the order_events
│   │                            #   fact table + orders state projection, preloads state on restart
│   └── order_query.go           # Query layer: OrderRow/EventRow/TradeRow/OrderFilter and the
│   │                            #   6 query methods used by the agent (see below)
└── agents/
    ├── agent.go                 # Agent: ReAct question-answering loop, Ask(question), max 8 steps,
    │                            #   system prompt with domain semantics and attribution guidance
    ├── llm.go                   # Chatter/Client LLM abstraction; Alibaba Cloud Bailian client
    │                            #   (DashScope OpenAI-compatible mode, env-var configuration)
    └── tools.go                 # Tool definitions (name/description/execute); orderTools wraps
                                 #   the 6 OrderStore queries as LLM-callable tools
```

Note: `matching/consumer.go` and `matching/skiplist.go` are comment-only stubs; the actual consumer logic lives in `OrderBook.OnBatch`, and the actual skiplist implementation is in `matching/structure/pooled_skiplist.go`.

Dependency directions:

```text
main → matching → orderlog → common/protocol
              ↘ persistence ↗
  (agents → persistence + orderlog data types)

agents → persistence, orderlog (types)
```

## Order Book Flow

Orders are processed **asynchronously**: the public API only enqueues a command; results are emitted through published event logs.

```text
Caller goroutine(s)                     Per-market consumer goroutine (single)
───────────────────                     ─────────────────────────────────────

PlaceOrder / AmendOrder / CancelOrder
(engine.go)
        │
 marshal Command (JSON/sonic)
        ▼
EnqueueCommand ──RingBuffer.Claim/Commit──► RingBuffer[InputEvent] (cap 32768)
        (lock-free MPSC, CAS + spin                 │  consumer loop (busy-spin,
         backpressure when full)                     │  drains up to 1024 events per batch)
                                                    ▼
                                            OrderBook.OnBatch
                                                    │
                                                    ├─ 1. SeqID guard (prepareCommand):
                                                    │      assign cmd.SeqID,
                                                    │      gaps → suspend market, dups dropped
                                                    │
                                                    ├─ 2. WAL AppendBatch + group commit
                                                    │      (see WAL flow below) — BEFORE matching;
                                                    │      the whole batch must be durable first
                                                    │
                                                    ├─ 3. executeCommand (in order):
                                                    │      state check (Running/Suspended/Halted)
                                                    │      → placeOrder / cancelOrder / amendOrder
                                                    │
                                                    ├─ 4. Matching loop: peek best opposite
                                                    │      price (skiplist Min) → pop maker →
                                                    │      match log (maker price, TradeID);
                                                    │      iceberg replenish at queue tail;
                                                    │      resting orders inserted (FIFO per price)
                                                    │
                                                    └─ 5. Publish []*OrderBookLog synchronously
                                                           via PublishLog (Memory/Discard sink);
                                                           MQ publishing is left to the host
```

Details worth knowing:

- **Concurrency model**: producers are arbitrary goroutines competing for ring slots via CAS; all book state is owned by the single per-market consumer goroutine, so no locks are needed inside the book. Per-market total ordering comes from the single consumer; there is no global sequencer across markets.
- **Reads are serialized with writes**: `Depth`, `GetStats`, and `TakeSnapshot` are enqueued as query events on the same ring buffer and answered through a response channel, giving a consistent view.
- **Order types**: limit, market (including quote-size buys), IOC, FOK (two-phase liquidity pre-scan), post-only (rejects if it would cross), and iceberg orders (full size while aggressive; visible/hidden split only when resting; replenishment loses queue priority).
- **Book state machine**: `Running` / `Suspended` (place/amend rejected, cancel allowed) / `Halted` (all rejected). WAL failures suspend the market.
- **Shutdown**: `MatchingEngine.Shutdown(ctx)` rejects new commands and drains every book's ring buffer in parallel; remaining events are fully processed before the consumer exits.

## Order Store (SQLite Projection)

`persistence/order_store.go` bridges matching and querying. `OrderStore` implements the `PublishLog` interface, so the same event stream that leaves the matching engine is consumed synchronously into SQLite:

- **`order_events` fact table** — every state transition (open/match/cancel/amend/reject) with sequence IDs, both sides' order IDs, and reject reasons. This is what makes questions like *"why did this happen?"* answerable, not just *"what is the current state?"*.
- **`orders` state projection** — the current snapshot per order, rebuilt from the event stream and preloaded back into memory on restart.

`persistence/order_query.go` exposes the query layer used by the agent — row types (`OrderRow` / `EventRow` / `TradeRow`), an `OrderFilter`, and 6 query methods on `OrderStore`:

| Method | Purpose |
|---|---|
| `FindOrders` | Fuzzy order lookup by user / symbol / time range / status |
| `GetOrder` | Current snapshot of a single order |
| `GetOrderEvents` | Full state-transition timeline of an order for attribution |
| `GetOrderTrades` | Fill details for an order |
| `GetMarketTrades` | Market-wide trades in a time range, useful for checking whether the price was ever touched |
| `GetUserOpenOrders` | A user's resting orders |

## AI Order Query Agent

`agents/` turns the order store into a natural-language order-support assistant. Users can ask fuzzy questions — *"why wasn't my 3pm order fully filled?"* — and the agent figures out which data to pull and how to explain it.

How it works:

1. **Tools**: `orderTools` (`agents/tools.go`) wraps the 6 `OrderStore` query methods above as LLM-callable tools, each with a name, description, and execute function.
2. **ReAct loop**: `Agent.Ask(question)` (`agents/agent.go`) runs a *reason → act → observe* loop. At each step, the LLM either emits a tool call or a final answer, with a hard cap of 8 steps. The system prompt includes domain semantics (order state machine, TIF behavior, field meanings) and the attribution strategy, so the agent can locate candidate orders first, then walk each order's event timeline to explain *why* — including multi-order matches, which are attributed one by one.
3. **LLM abstraction**: `Chatter` / `Client` (`agents/llm.go`) decouple the agent from any specific provider. The included implementation talks to Alibaba Cloud Bailian in DashScope OpenAI-compatible mode, configured via environment variables (`BAILIAN_API_KEY`, etc.).

End-to-end data flow:

```text
orders → matching engine → orderlog.OrderBookLog events
       → persistence.OrderStore (PublishLog sink) → SQLite
       → agents.Agent answers questions through the 6 query tools
```

## WAL Flow

The WAL lives in `persistence/wal.go`. There is **one write path**: every producer — including each order book's consumer goroutine — writes through `WALEngine.AppendBatch` and the channel-based group committer.

### Concurrency management & pipeline

```mermaid
flowchart TD
    subgraph Producers["Producer goroutines (any number)"]
        OB["OrderBook consumer<br/>(hot path, per market)"]
        FL["Flush()<br/>forced flush"]
    end

    subgraph Engine["WALEngine"]
        BC["batchChan<br/>chan *WriteTask (cap 100000)"]
        STOP["stopChan (closed by Close)"]

        subgraph GC["Group Committer goroutine (single)"]
            SEL{"select"}
            GATHER["gather:<br/>up to MaxBatchSize = 1000 records<br/>or MaxFlushDelay = 1 ms"]
            RB["grocksdb.WriteBatch<br/>+ pendingTasks"]
            WRITE["db.Write(wo, batch)<br/>wo.Sync = false"]
            FLUSH["db.FlushWAL(true)"]
            ACK["fan-out result:<br/>one Done channel per batch task"]
        end
    end

    DB[("RocksDB<br/>manual WAL flush<br/>WALBytesPerSync = 64KB")]

    OB -->|"AppendBatch([]WALRecord)<br/>blocks until durable,<br/>100 ms enqueue timeout"| BC
    FL -->|"isFlush task"| BC

    BC --> SEL
    STOP -->|"Close(): close(stopChan)"| SEL
    SEL -->|"batch task received"| GATHER
    GATHER --> RB
    SEL -->|"stopChan closed:<br/>drain remaining tasks, final flush, exit"| RB
    RB --> WRITE --> FLUSH --> ACK
    WRITE --> DB
    FLUSH --> DB

    ACK -->|"err per batch"| OB
```

### How it works

1. **Hot path (unified)**: the order book consumer drains a batch of commands from its ring buffer, marshals them into `[]WALRecord`, and calls `AppendBatch` — which blocks until the group committer has fsync'd the whole batch. Only then are the commands matched, in order. This makes WAL-before-matching strictly true: a command is never matched before it is durable. Query events act as barriers — pending commands are flushed and executed before the query is answered, so reads see a consistent view.

   **Key format**: WAL keys are composite `(marketID, seqID)` keys — `[2-byte big-endian marketID length][marketID bytes][8-byte big-endian seqID]`. Since SeqIDs are assigned per order book rather than globally, the market prefix gives each market its own ordered keyspace inside the shared RocksDB instance and prevents cross-market key collisions.

2. **Channel-based group committer**: `WALEngine.startGroupCommitter` runs a single goroutine that drains `batchChan` (capacity 100,000):

   - Task granularity is one `AppendBatch` call (a slice of records), with a single `Done` channel per task — one ack per batch, not per record.
   - Batching: after the first task of a batch arrives, the committer keeps gathering until **MaxBatchSize = 1000 records** or **MaxFlushDelay = 1 ms** has elapsed, whichever comes first.
   - A flush is `db.Write` (with `Sync=false`) followed by `db.FlushWAL(true)`, then results are fanned out to the waiting `Done` channels. A batch either lands in full or fails in full (single `WriteBatch`, single flush).
   - `Flush()` enqueues a marker task that forces any pending batch to be flushed and waits for it — used by tests and graceful shutdown.
   - Backpressure: producers time out after 100 ms if the channel is full (`ErrWALTimeout`).
   - Flush statistics (count, avg/min/max latency, commands per flush) are tracked in `WALFlushStats`.

3. **RocksDB configuration**: manual WAL flush mode, `WALBytesPerSync = 64KB` (RocksDB syncs the WAL file every 64KB written), 256MB max log file, keep 2 log files, no fsync per write — durability comes from the explicit group-commit flush.

4. **Shutdown**: `MatchingEngine.Shutdown` drains every book's ring buffer first — and since `AppendBatch` blocks until durable, all matched commands are on disk at that point. `Close()` then closes `stopChan`; the committer drains all remaining tasks, performs a final flush, and exits. Shutdown waits for the committer via a `WaitGroup` before closing the DB.

5. **Recovery**: `ReadLogs(marketID, lastProcessedSeq, handler)`, `ReadRange(marketID, start, end)`, and `LastOffset(marketID)` support per-market replay through prefix-bounded iteration over each market's keyspace. After `RestoreFromSnapshot`, the engine replays each restored book separately: entries with `SeqID > book.LastCmdSeqID()` for that market are fed back through the normal `EnqueueCommand` path.

### WAL current status

The WAL layer is **not finished** — the README describes the current state, and this section will be updated as it evolves.

Known gaps:

- `WALEngine.Close()` is not idempotent (calling it twice panics); engine shutdown does not automatically flush/close the WAL — callers must do it explicitly (`main.go` shows the intended sequence: `engine.Shutdown` → `walEngine.Close()`).
- `RingBuffer.SupportRecover()` is an unimplemented stub; the `EngineManager` and the HA scaffolding in `common/models.go` are placeholders.

## Durability Contract

- A command is considered committed only after WAL `AppendBatch` returns nil (i.e. the group commit — `db.Write` + `FlushWAL(true)` — has completed).
- The matching engine never mutates in-memory book state before WAL commit: `executeCommand` runs strictly after the batch containing the command is durable.
- If `AppendBatch` returns an error or times out, the market is suspended and the affected commands are dropped.
- After a process crash and restart, all committed commands are replayed exactly once: recovery restores the latest snapshot, then replays each market's WAL from the snapshotted `LastCmdSeqID`; replayed commands keep their original SeqIDs and re-appending them to the WAL is idempotent (same key, same value). Note this requires the host to call `RestoreFromSnapshot` on startup — the demo `main.go` does not wire this up yet.
- Commands that were enqueued but not WAL-committed before a crash may be lost and must be retried by the client. The public API (`PlaceOrder`/`AmendOrder`/`CancelOrder`) returns after enqueue, not after commit, so clients must retry with idempotent order IDs.

## Dependencies

- [grocksdb](https://github.com/linxGnu/grocksdb) — RocksDB bindings (requires the RocksDB C++ library)
- [udecimal](https://github.com/govalues/udecimal) — fixed-point decimals for prices and sizes
- [sonic](https://github.com/bytedance/sonic) — JSON serialization
- [testify](https://github.com/stretchr/testify) — tests
- SQLite (`github.com/mattn/go-sqlite3`) and an OpenAI-compatible LLM API (Alibaba Cloud Bailian) for the agent