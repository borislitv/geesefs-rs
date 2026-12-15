# GeeseFS Rust rewrite: authoritative project brief

## User request

Implement a Rust replacement for GeeseFS in the separate repository
`borislitv/geesefs-rs`. BMAD was initially required; the user subsequently made
its use optional. Keep concise history/reasons in source; retain detailed
verification evidence in ignored result directories. The initial primary
constraint was better memory behavior and faster operation than the Go reference,
with preserved required behavior. The current operator scope below supersedes
the Go-relative measurement gates. Always look for suitable ready-made Rust
crates before implementing a component; in particular, reuse an existing FUSE
implementation.

The prior Go optimization experiment is historical evidence, excluded from
acceptance comparisons by the operator on 2026-11-02. Its upstream PR239 was
closed without merge; native metadata/conditional-response checks also expose
unequal behavior. Preserve its raw measurements. This does not imply that Go
cannot be optimized or that Rust automatically improves memory or speed.

## Upstream Foyer and LIST observations — 2026-12-15

The operator authorizes an exact [official upstream Git revision](dependency-decisions.md#upstream-foyer-recovery--2026-12-15)
including #1296 until a suitable release is available. This supersedes the
registry-only requirement for Foyer. Use recovery concurrency 32, preserve
v0.1.24 media, and attribute outgoing S3 LIST traffic to bounded repository and
reason labels. Listing policy and deployment are separate work.

## Standard Foyer scope — 2026-11-17

Use the unmodified Foyer library and its native hash index; maintaining the
downstream fork for optional-cache behavior is rejected. Reinsertion remains
enabled through supported policy hooks. Losing some optional cache hits during
recovery is accepted; wrong returned bytes, blocked filesystem requests and
misleading telemetry are not.

Qualify ordinary reuse/restart and continued population, bounded source fallback,
runtime ownership and memory before the authorized scoped reader trial. The
operator permits a one-time cold L2 transition on that reader; preserve source
data, resource settings, metadata freshness and writer durability. This does not
authorize other-reader rollout. Website updates are explicitly out of scope.

The first comparison retains 128-KiB records. Native index occupancy is not exposed
by the upstream API: do not keep a shadow index for metrics or fabricate a zero.
Nominal sizing allowances are not an enforced native-index or recovery RSS bound.
The former complete-hit-recovery and hard-slot-cap assertions are historical fork
contracts, not requirements to reproduce with another custom engine.

Keep the current library contract in [dependency decisions](dependency-decisions.md)
and remove superseded fork-specific tests, helpers and documentation with the code.
Detailed execution plans and receipts remain outside the source diff.

## Previous operator scope — 2026-11-13

The operator accepted the synthetic fixed-capacity recycling controls, stopped
the long artificial population test and authorized traffic readmission on the
existing scoped reader. Preserve the completed and partial traversal/workload
evidence without promoting it to full inventory-turnover or traversal acceptance.

The current task corrects read metrics so validated L2 delivery is a cache hit,
audits related byte/operation/failure boundaries and exposes S3 operation traffic.
The operator authorized the implementation PR/merge, the next full release,
updating that reader, and migrating its dashboard to the new contract without
old-schema fallbacks. Assess payload and metadata offload under existing traffic;
retain the inventory, freshness/durability contract and resource settings.

The subsequent operator clarification prioritizes complete L2 population/reuse,
honest metrics, bounded diagnostic logs and avoiding unnecessary S3 requests.
Run short synthetic and functional checks on the development VM; the serving
reader receives only a verified release followed by bounded live verification.
Do not resume long population or comparative benchmark campaigns.

Go comparisons and new Go/A-A campaigns are no longer requested acceptance gates.
Retain historical comparisons and failures with their original scope rather than
promoting them to passes. Report the new reader's total and peak RSS, allocator
and cgroup/file/kernel memory before, during and after traversal and payload
tests. Reclaim starts or cumulative traffic alone do not prove completed physical
region reuse. This scoped release/update authorization does not authorize broader
rollout or source-data writes; unresolved compatibility and
functional failures remain explicit. Earlier statistical gates below are retained
as the historical measurement contract, not prerequisites for this current task.

### Follow-up scope — 2026-11-14

The previous metrics release and scoped reader update are complete. The next task
prioritizes total successful userspace delivery against actual consumed S3 GET
body bytes, with requested L1/L2 breakdowns as secondary views. These descriptive
ratios must preserve missing/reset/zero/negative cases and must not be labelled a
causal benefit of L2. Reorganize the existing dashboard using the current exporter
schema. The subsequent delivery instruction below separately authorizes the next
release and the existing scoped reader update.

Independently compare metadata request paths with public Go 0.43.9 source and
reproduce concrete excess HEAD/LIST work. Preserve authoritative RAM metadata,
bounded negative caching and the existing TTL. Reuse already proven complete
listing coverage without treating a speculative attempt or partial page as
authoritative absence. Source-confirmed or reproduced remaining findings remain
explicit; identifying one does not imply that every finding is repaired.

### Delivery priority — 2026-11-14

The operator now prioritizes shipping the verified complete-coverage correction as
a new full versioned release and updating the existing scoped reader. Preserve its
persistent inventory, payload/entry budgets, TTL, argv and rollback. Run short
disposable mounted-FUSE/S3 compatibility checks on the development VM before the
guarded handoff and bounded live checks.

After that update, route the entire mirrors HTTP prefix on that reader through the
filesystem instead of the existing direct-S3 nginx proxy, with a source-backed
configuration, exact rollback and full/Range response verification. This additional
natural traffic replaces no correctness gate and does not authorize artificial
population, other-reader rollout or source-data writes. Defer dashboard redesign
until the code and routing are delivered; then research public dashboard guidance
and make the operational questions and partial-coverage boundaries understandable.
Full compatibility, turnover and production/performance acceptance remain open.

### Payload ownership simplification — 2026-11-14

The operator requested removal of the application's retained clean RAM payload
cache and maximum reuse of Foyer's supported APIs. Clean bytes may be owned by
active reads, subscribed consumers and published replies; independent reuse goes
through the persistent tier and its backing-file page cache. Authoritative RAM
metadata and dirty writer/fsync ownership remain required. Eligible validated
source fills populate L2 without waiting for a RAM capacity victim. Without an
eligible funded persistent tier, fetch only required bytes.

Remove tests specific to deleted retention/loan/refill mechanisms and redundant
checks; preserve failure-sensitive coverage of returned bytes, bounded ownership,
cancellation, progress, generation and durability. Acceptance includes independent
WOOF review of correctness and architecture, particularly redundant structures,
copies and source GET/HEAD/LIST work. Verify exporter, benchmark and dashboard
contracts against the new source vocabulary and removed retention gauges. This
development task requires a draft PR; the previous release's serving authorization
does not automatically deploy this redesign. Performance and full compatibility
remain separate, unaccepted gates.

### Subsequent release authorization — 2026-11-14

The operator subsequently requested completion of the rewrite, short local
functional checks, a new full release and an update of the existing MOW reader.
Complete the identified correctness/progress repairs and verify the actual release
binary before that guarded handoff. Preserve the persistent inventory, metadata
freshness, writer durability, resource settings and rollback. This authorizes the
existing scoped reader only; it does not close the separate full-compatibility,
sustained-performance or inventory-turnover gates. Coordinate the dashboard source
schema with the new exporter and keep any transition's partial coverage explicit.

### Cold-cache storage follow-up — 2026-11-15

The operator authorized replacing the existing scoped reader's active L2 with a
cold approximately 1.5-TB cache on its NVMe cache filesystem, deleting the old
active cache and reducing nginx's disk-cache allowance to approximately 1 TB.
Complete the index-sizing, other-cache/memory-pressure and current-log analysis
before restarting. Qualify automatic index scaling and expected-fallback log
levels through public behavior, preserve real errors and verify the exact build
before the guarded handoff. Separate application-managed cache directories and
verify actual free space after nginx's reduction. This does not authorize other
reader/writer changes or close broader compatibility/performance acceptance.

### Read-path correction scope — 2026-11-15

Correct required-only source ranges and terminal-tier fallback planning, retain
eligible population through bounded metadata contention, and remove redundant
payload initialization using supported APIs. Preserve budgets, freshness, writer
durability, both existing checksums, dependency versions and media format. Verify
integrated regressions and short disposable mounted controls before delivery;
local decode controls alone do not establish end-to-end performance or close
the known hardlink and broader compatibility gaps.

## Target and reference

- Initial target: Linux, S3-compatible storage, and the extended metadata used by
  Yandex S3; both filesystem readers and writers are required.
- Deployment clarification, 2026-11-01: the primary target is an LXC container
  serving nginx, rsync and golist. Kubernetes/containerd is not a prerequisite;
  actual container confinement and host-kernel support must be checked in LXC.
  Prefer official upstream libraries over forks, including at a modest speed cost.
- Priority clarification, 2026-11-02: read-only serving is the first performance
  target. Preserve writer correctness; prioritize read, metadata and cache work.
- Primary Go reference: `yandex-cloud/geesefs` release 0.43.9, source
  `80c214ef14f620d93407454fc76ca01dd71fa25f`. Preserve exact source/build hashes
  and distinguish rebuilt benchmark executables from installed readers. The
  experimental revision `5c0884c9e8799bbab93e2d4102fdc15e9c079e0d` remains
  archived evidence, not an acceptance candidate.
- Local reference checkout is supplied by the operator to the BMAD invocation;
  do not depend on a developer-specific absolute path in source code.
- Compatibility must be derived from source/tests, including both supported
  behavior and documented POSIX limitations. Explicitly inventory other OSes,
  Azure backends and optional features instead of claiming unsupported parity.
- Preserve license notices for any reused or translated upstream code.

## Acceptance gates

1. A documented compatibility matrix covers mount/CLI configuration, lookup and
   directory pagination, extended S3 metadata, permissions/xattrs, symlinks,
   mtime, Range/EOF, read-after-write, truncate, rename/delete, multipart writes,
   fsync durability/failure propagation and relevant client behavior.
2. A dependency decision record precedes custom infrastructure: evaluate existing
   crates against the real requirements, select supported implementations and
   justify any narrow missing adapter or custom component.
3. Independent full-byte and metadata checks pass for rsync full/delta and writer
   paths, nginx full/Range-style reads and error/cancellation/retry scenarios.
   Passing unit tests alone is not full FUSE/S3 interoperability acceptance.
4. Paired Go/Rust workloads hold data, budgets, hardware, concurrency and cache
   state constant. Report peak/steady RSS and cgroup/heap/kernel cache separately,
   payload and metadata throughput, and p50/p95/p99 latencies with repetition
   and variance. Include daemon/client user/system CPU, total cgroup CPU,
   normalized CPU cost and throttling independently of elapsed time. Preserve
   failures and original measurements; changed object generations invalidate
   equivalent-workload acceptance.
5. The implementation demonstrates lower memory use and faster operation across
   the agreed representative workloads during normal, sustained operation of a
   long-lived mount, including throughput, p50/p95/p99 latency and CPU cost.
   Cold startup/listing cost remains reported separately; winning cold start is
   not required by the operator's 2026-10-29 clarification. Preserve adverse
   measurements without treating a cold-only regression as a steady-state gate.
   Do not weaken correctness/durability, invent acceptance percentages or mark
   the performance gate passed before representative measurements exist.
6. Reviewable source, dependency lockfiles, meaningful tests, benchmark tooling,
   reproduction commands and explicit remaining gaps are committed to a task
   branch and delivered through a draft PR. Production acceptance is separate.

Operator clarification, 2026-11-01: Go-relative superiority is required only for
correctness-equivalent behavior. Where a reference is demonstrably logically
weaker, such as missing a permission-only change at an unchanged content ETag,
Rust need not outrun that weaker operation. Preserve raw rates and resource
measurements, document the specific semantic difference and distinguish necessary
work from avoidable overhead. Do not exempt unrelated payload, writer or memory
losses without evidence, or claim a joint pass from this clarification alone.

Operator clarification, 2026-11-02: replace strict improvement in every metric of
every pair with [paired statistical screening](performance-methodology.md).
Require at least eight independently mounted pairs and an actual same-executable
A/A arm under the same workload/resources. Resample mounts, not individual calls.
Declare target superiority separately from A/A-noise-relative non-inferiority;
publish all effects, confidence intervals and inconclusive results. Historical
four-pair experiments cannot be promoted to acceptance by reanalysis. An A/A
noise allowance is not a practical production regression budget or a substitute
for sustained correctness-equivalent target-environment acceptance.

Operator cache clarification, 2026-11-02: parity with Go 0.43.9 is the primary
cache contract. Bounded negative caching under the same configured metadata TTL
is accepted; do not require immediate external-create visibility beyond Go's
behavior. Use the existing explicit Rust negative-cache configuration in read-only
comparisons. More granular cache TTL controls are future work, not a prerequisite.

Operator disk-cache clarification, 2026-11-11: the scoped deployment has one
trusted user and accepts ordinary downloaded-copy semantics. Do not add a source
GET solely to reauthorize KMS access on each L2 hit. Normal namespace, permission
and object-generation validation remain required; this decision does not promise
retroactive revocation of already downloaded bytes or multi-tenant isolation.
Occasional disk-cache slowdowns are accepted. The authorized HDD trial checks
functionality, persistence and resource use, not superiority over RAM for every
access pattern. Retain adverse measurements and keep the broader Go-relative
acceptance decision separate.

## Working boundaries

Use dedicated disposable fixtures for writes and failure injection. Existing
readers, mounts, data, writer schedules and credentials are not part of this
general development workflow. On 2026-11-02 the operator explicitly authorized one
[read-only serving trial](pr-context.md#scoped-serving-trial--2026-11-02), retaining
traffic and existing cache limits. On 2026-11-03 a separate authorization extended
the trial to a second read-only reader with the same source-matching executable
and budgets, followed by an explicit authorization for a third read-only reader.
A subsequent explicit update authorizes the metrics build on those same three
readers, sequentially, with a 49152-MiB total payload budget and 30 million metadata
entries. Protocol/namespace/metrics checks pass; larger-cache benefit and fair
historical CPU/memory comparisons remain unestablished.
These exceptions do not authorize broader rollout or production
failure injection, and do not close acceptance. The user confirmed
the public repository: source and reproducible fixtures are public; credentials,
deployment identities and private operational evidence are not project artifacts.

On 2026-11-11 the operator separately authorized a withdrawn-reader HDD trial with
a 2-TiB configured payload file, another reader's hourly HTTP log and independent
rsync/HTTP controls. Existing payload/entry limits remain fixed. Keep raw failures
and resource observations private, distinguish allocation from populated capacity,
and verify restart on the existing inventory. Traffic admission must remain
withdrawn until a separate operator decision, including after cleanup or failure.

Use public upstream code and public crates only. Do not export internal Arcadia
libraries, translated internal code or internal-only dependencies without
explicit authorization. Preserve public source/license provenance. Keep the
implementation in the GeeseFS style: direct filesystem/S3 operations, explicit
buffer ownership and minimal abstraction, expressed idiomatically in Rust.
The user additionally requires no unsafe code in this package. Enforce the
restriction at compilation for every target and use safe dependency APIs.

All implementation work follows the repository's `AGENTS.md`, especially the
performance gate, public-source boundary and mandatory reuse-first rule. Use
finite command/external-operation timeouts and noninteractive SSH without
questions or authentication prompts.

## Current diagnostic priority

Attribute substantial CPU costs and read waits through profiles, FUSE/scheduler
events and controlled comparisons before another runtime fix. Keep instrumented
timings separate from acceptance. Higher CPU allocations are allowed when applied
equally to Rust and Go 0.43.9; report actual filesystem/client, backend and parent
limits, workers and pressure counters. Resource sensitivity is not a source fix.

The [listing diagnosis](performance-listing-diagnosis.md) attributes the default
loss to repeated absent-name probes. Eight controlled blocks verify the existing
explicit negative cache; use 64 misses per directory and one-minute stat TTL.
The default stays zero and five seconds was only a separate expiry probe.

The earlier frozen Rust executable lacked cross-UID wiring. Current explicit
`allow_other` uses the supported fuser access policy, with owner-only and file-mode
controls in a [public native fixture](testing.md#cross-uid-mount-access--2026-11-02).
Target service/profile compatibility and large-namespace memory remain open.
Observed reader memory is anonymous; the absent existing listener still blocks
live-heap-owner attribution. Small fixtures do not establish a whole-process bound.

The new optional [Prometheus listener](metrics.md) adds constant-time cache,
namespace and allocator/RSS observations for future runs. Previously installed
binaries still lack these series; no live-heap profile, historical hit rate or
larger-cache benefit is implied by the implementation.

[Architecture](architecture.md) describes retained corrections, and
[history](change-history.md) records their confirmed causes. Frozen
[measurement pages](performance.md) preserve exact-source tables and limitations;
[next work](next-work.md) lists actionable gaps. Short controls, missing/noisy
observations and a partial native-S3 run do not establish sustained acceptance.
FUSE io_uring remains an upstream watch and passthrough remains deferred. The
original disk-cache deferral was superseded by the separately authorized
[persistent-tier work](disk-cache-design.md) and scoped HDD trial above; neither
closes production acceptance. No single profile proves that all optimization
opportunities are exhausted.
