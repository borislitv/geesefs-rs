# Locking and progress audit

Audit scope: all application-owned `Mutex`/`RwLock` fields in `src/`, their
acquisition paths, nested ownership and work performed before release. This is
not a proof that no workload can contend. SDK, fuser, Tokio, allocator, Moka and
Papaya internals remain versioned dependencies, not lock-free application claims.
The package continues to forbid unsafe code and uses safe dependency APIs only.

## Shared hot paths

| Domain | Ownership and retained synchronization | Correction / remaining cost |
| --- | --- | --- |
| `Namespace` | One name/transaction mutex; inode owners in a private Papaya weak index | Inode resolution does not acquire it. Flush/ancestor checks use dirty indexes. Directory scans seek children and yield every 128 steps. Rename scans only its source bindings. Eviction does not wait for an inode state acquired by a concurrent resolver. |
| Active fill chunks | Per-producer immutable owners under a short mutex | Only subscribed readers can share published chunks; registry ownership ends with the producer. Followers obtain output admission before waiting with these owners. If admission would queue, release the subscription first so it cannot pin bytes needed by an earlier FIFO request. |
| Cold lookup and page flights | Register under the namespace lock; retire with the flights mutex alone | Subscribers wait outside both locks. Lookups recheck the outcome; page waiters recheck the cache once with their own cursor. Mutations take their own observation and skip an already owned preload. |
| Pending spill batch | Short mutex over admitted copies and jobs | Take the complete group before any native enqueue. No lock spans enqueue, wait or shutdown. |
| FUSE file/directory registries | Separate short map transactions; clone owners before using them | File release drops its owner outside the registry. Directory open no longer waits for inode state or writes a reply while holding its registry. A shared file-handle lookup still takes a short registry lock. |
| FUSE admission | Closing flag plus fast try-acquisition; a saturated fixed receiver waits on the existing semaphore after unlocking | At most one pending callback per receiver, with WRITE input still ingress-funded. The same absolute deadline covers admission and execution. Async owners retain permits through post-reply work; shutdown drains them even if not yet scheduled. |
| FUSE handle admission | One owned semaphore for files and directories, bounded by `entry_limit` | Idle open handles do not consume request concurrency. Directory owners pin their inode and release its open count only on actual destruction; shutdown drains the registry after requests finish. Permits and byte charges follow the same owner. |
| Metadata admission | One global semaphore for directory type resolution and expired-attribute refresh | READDIRPLUS admits before creating each borrowed future and polls at most `max_requests` futures per page in output order. One admission waiter per page; no detached per-entry tasks. Fresh attributes bypass the semaphore. Errors, full frames and deadlines release pending work and permits. |
| Required L2 eligibility | Existing caller-funded FIFO read admission; at most four blocking workers | Namespace, inode and final namespace checks acquire guards sequentially, never nested. Final revalidation observes a parent move begun during inode contention. Guards are released before I/O. Timeout/cancellation leaves the actual worker's slot and credit owned until completion. |
| Optional L2 population | Immediate namespace/inode eligibility checks and bounded application spill admission | Source fills share one cumulative admission-wait allowance. Revalidate generation after waiting; release inode state before copying/enqueueing. Actual read and spill jobs retain independent existing funding. |

There is no retained clean-payload cache mutex, loan registry or upload/lending
activity lock. Writers exclusively own the flush reserve. Writer input is copied
into its admitted block before acquiring namespace
and inode-state locks; validation and extent/generation publication stay atomic.

## Object-local and lifecycle locks

| Field(s) | Critical section / await boundary | Assessment |
| --- | --- | --- |
| `Inode::state` | Metadata, generation, counters, sparse extents and upload reconciliation; no network await | Snapshots share immutable extent backing. Editing a pinned generation copies the funded tree; commit may filter newer writes. A heavily mutated inode can still delay namespace-to-state transactions. |
| `Inode::flush` | Async per-object commit/rename/delete gate, deliberately spans backend I/O | Serializes conflicting durability operations, not independent files. Multi-inode rename acquires gates in inode order. Removing it would weaken commit/delete ordering. |
| `Inode::preload` | Async per-directory single-flight, spans LIST and yielding admission | The namespace mutex is released between bounded scan batches. Publication rechecks epoch/binding after each admission; same-directory waiters remain subject to the request deadline. |
| `Inode::pattern`, `OpenFile::pattern` | Small adaptive-history updates, at most 64 samples | Per-handle policy in normal FUSE reads; legacy inode-only API has a per-inode pattern. No backend work or payload copy under the lock. |
| `Inode::read_fills` | Register/query/retire in-flight intervals; notify followers | Short per-inode registry transactions; published owners have a separate per-producer mutex. Overlapping same-generation reads wait after unlocking; disjoint fills proceed independently. No registry entry survives producer completion/error/cancellation. |
| FUSE `Directory` cursor | Async per-open-handle pagination/cookie gate, spans LIST and bounded attribute refresh | Same-handle readdir is serialized to preserve cursor semantics; separate handles are independent. Attribute requests within a PLUS page overlap while replies retain cookie/name order. |
| FUSE `notifier` | Clone configured sender before kernel notification | Actual potentially blocking notification runs on a separately admitted blocking worker without the mutex. |
| FUSE `namespace_retirement_scan` | One serialized high-water cursor, up to eight detached batches; file retirement and shutdown take all slots | Inspect at most 128 nodes per batch, try-lock state, retain only shared names. Release namespace/state/scan guards before notification. Never await a related parent invalidation from lookup/readdir; it can need the kernel lock held for that reply. |
| FUSE `shutdown_error` | Terminal diagnostic publication/take | Not a request hot path. |
| `RangeSink::owner` | Split an already admitted reservation | Per-producer, no allocation or channel send while locked. Channel backpressure happens after release. |
| `IamProvider::cache` | Async single-flight token refresh, spans timeout-bounded HTTP | Cold/expired IAM identity requests can share a network wait. Cached credentials return promptly; this does not block executor threads or apply to other authentication modes. |
| `UploadBody::pending` | `Mutex::get_mut` through exclusive body polling | No runtime lock acquisition. It supplies the SDK's `Sync` bound for a `Send` future; network polling does not hold a mutex guard. |

READLINK clones its bounded target before sending a kernel reply, so a blocked
reply cannot retain inode state and indirectly block namespace transactions.
Metrics use try-lock snapshots and return unavailable instead of joining a queue.

## Residual scaling risks

- Full-capacity namespace eviction still searches canonical owners. Async admission
  yields after at most 128 examined nodes; only public synchronous installation
  completes its finite scan synchronously. Each admission starts after the last
  successful victim and wraps once to its own initial high-water mark. All-pinned
  pressure still costs O(cached inodes) overall, not constant-time eviction.
- Nonempty PLUS prefixes and detached invalidation do not ensure that actual
  `FORGET` catches up with new kernel ownership. The over-capacity flat native
  traversal remains a failing progress gate; do not release fake lookup owners
  or publish an exhausted cached remainder as successful EOF.
- Tombstone cleanup pops only expired entries in fixed-lifetime insertion order.
  A large simultaneous expiry can still cost one sweep. Pending-prefix checks
  and large move/delete transactions still cost their registry or subtree.
- A follower pins the requested chunk slices under the producer mutex and copies
  outside it. Profile large active windows and concurrent followers separately.
- Namespace publication/preload/page validation can process a bounded backend
  page and acquire object-local state. Sustained writer/metadata pressure and
  same-inode fragmentation need target-environment hold/wait profiles.

The [diagnostics](testing.md#namespace-progress--2026-11-06) test removed global
serialization and preserved writer contracts. They do not prove zero tail
latency, mounted performance acceptance or the absence of locks inside dependencies.
