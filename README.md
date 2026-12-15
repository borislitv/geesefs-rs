# geesefs-rs

Experimental Linux/S3 GeeseFS replacement for readers and writers.
**Not accepted for production:** compatibility and comparative performance remain
incomplete. Three separately authorized read-only readers are covered by the
[scoped serving trials](docs/pr-context.md#scoped-serving-trial--2026-11-02),
without general deployment acceptance.

The goal is preserved filesystem/S3 behavior with lower memory use and faster
normal, sustained operation than **Go 0.43.9**, the primary reference. Earlier
unmerged Go optimization results remain historical evidence. A language change,
passing unit tests or a favorable workload does not establish acceptance.

Compare correctness-equivalent behavior: do not reproduce demonstrated stale
metadata or weaker durability to win. Go-equivalent bounded negative caching is
accepted; immediate external-create visibility beyond Go is not an extra gate.

## Development

Use Rust 1.100.0+ with rustfmt/clippy and Python 3.12+ with
`requirements-fixture.txt`. The [pinned upstream Foyer revision](docs/dependency-decisions.md#upstream-foyer-recovery--2026-12-15)
requires Rust 1.100.0 and GitHub access for the first fetch. Other dependencies
come from crates.io. This package forbids unsafe code. Builds, mounted tests and
benchmarks use isolated disposable fixtures.

```bash
cargo fmt --all -- --check
python3 scripts/audit_public_sources.py
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
python3 -m unittest discover -s bench -p 'test_*.py'
```

The foreground binary integrates fuser, SDK-backed S3, bounded payload ownership,
paged namespace operations and generation-aware sparse/truncate/fsync writes.
See [architecture](docs/architecture.md) for delivered mechanisms and
[compatibility](docs/compatibility.md) for gaps.

## CI-built Linux snapshots

After the checks pass, GitHub Actions builds the Linux amd64 executable with
Rust 1.100.0 and the system allocator on Ubuntu 26.04. Push runs publish
a prerelease named `build-<full-source-commit>` in
[GitHub Releases](https://github.com/borislitv/geesefs-rs/releases).
Pull-request runs only upload a one-day Actions artifact. Standard runners are
used; no larger runner or persistent build cache is required.

Each snapshot contains `geesefs-rs-linux-amd64`, `SHA256SUMS` and `BUILD-INFO.json`
with the source commit, lockfile SHA256, Foyer source, toolchain, target,
allocator and Actions run URL. Pin the exact commit tag and independently
recorded binary SHA256 in deployment tooling;
do not follow `latest`. Existing releases are verified, never overwritten:
repeated builds must match the binary and source/toolchain provenance, while the
original run URL and its checksums remain attached to the published release.
CI compilation and library checks do not establish mounted filesystem or
comparative performance acceptance.

## Payload ownership and optional persistent cache — 2026-11-14

- `--memory-limit` keeps its existing payload budget in MiB. Independent opt-in
  `--metadata-limit '128 MiB'` bounds admitted application metadata owners; neither
  is an RSS/cgroup limit. Shared canonical attributes and keys avoid duplicate
  clean metadata while retaining COW writer baselines and pinned owners.
- Supply `--disk-cache-dir`, `--disk-cache-max-size` and `--disk-cache-regex`
  together to enable persistent payload L2. For example, a regex
  `'\.(deb|rpm)$'` selects resolved regular-file paths. There is no retained
  application RAM payload cache: reads own bounded active buffers and replies.
  Without an eligible funded persistent tier, fetch only required bytes.
  Persistent payload has no TTL or inactivity expiry.
- Use an existing private local directory outside the mount. Capacity is
  preallocated once; incompatible or damaged inventory is never automatically
  wiped. Engine/index/workspace funding reduces active data capacity within the
  same payload total. Eligible validated source fills populate Foyer independently
  of RAM pressure. Independent reuse goes through buffered file I/O/page cache,
  with source fallback during recovery, overload or disk failure.
- Persistent access scopes are supported for explicit known static credentials
  and anonymous access. Opaque/rotating/profile/IAM providers explicitly bypass
  persistence rather than sharing data under an inferred principal.

Since v0.1.22, native Foyer region size is selected automatically from cache
capacity. A 2 TiB cache uses 16 MiB regions, 2 TiB + 1 decimal TB uses 32 MiB,
and 10 decimal TB uses 64 MiB. Switching between layouts
requires an explicit offline cold transition; see
[cache geometry and operations](docs/disk-cache-operations.md#cache-geometry-and-cold-transition).

See [design](docs/disk-cache-design.md), [verification](docs/testing.md)
and [ownership](docs/architecture.md). Local regression/native checks are distinct
from representative performance and production acceptance.

## Earlier serving checkpoint — 2026-11-03

The optional [Prometheus listener](docs/metrics.md) is available through
`--metrics-listen 127.0.0.1:9469`. It observes payload reuse/eviction, byte admission,
namespace pressure and allocator/RSS without walking the namespace or calling S3.
Adding these observations does not establish that increasing the cache is useful.

- Explicit `-o allow_other` now admits other UIDs through the supported fuser
  session policy while retaining kernel permissions and the owner-only default.
  A public [three-case native regression](docs/testing.md#cross-uid-mount-access--2026-11-02)
  verifies independent readable bytes, default denial and mode-0600 denial.
  This closes the earlier frozen-binary access failure, not full target acceptance.
- The [listing diagnosis](docs/performance-listing-diagnosis.md) attributes five
  absent-name checks to 15 S3 requests per warm default-Rust listing. Eight blocks
  measure **18.493 ms** default Rust, **3.095 ms** with explicit negative64 and
  **4.190 ms** Go 0.43.9. Compare with the accepted explicit configuration and the
  same `--stat-cache-ttl=1m`; 64 is capacity per directory, not seconds. The cache
  default remains zero. Five seconds was only a separate expiry probe.
- [Read-shape controls](docs/performance-read-shape.md) complete 40 isolated mounts
  with genuine A/A controls and independent nginx/golist/rsync bytes. A separate
  bounded native-S3 attempt stops after five complete blocks on a dependency
  timeout, below the eight-pair gate. Short-window memory is not a plateau.
- [Classic dispatch controls](docs/performance-classic-dispatch.md) retain the
  reproduced rename-notification deadlock correction. Inline first polling is
  rejected for receive-thread liveness; extra receive loops retain allocation/rate
  objections. Other short scheduling/reuse trials remain absent and inconclusive.
- [Actual LXC checks](docs/performance-target-preflight.md) cover disposable
  nginx/rsync contracts. Target profile/service-user compatibility, sustained
  large-namespace memory, broad quality and representative comparative gates
  remain open.

## Measurements and remaining work

Use the [comparison contract](docs/performance.md) and
[paired statistical protocol](docs/performance-methodology.md): equivalent work,
at least eight independent mounts, same-executable/configuration A/A controls,
paired intervals and predeclared non-inferiority margins. Publish tails, CPU/work,
daemon/client RSS and allocator/cgroup/file/kernel memory separately. Missing or
biased observations stay inconclusive; sampled late means do not prove a plateau.

Frozen checkpoints retain favorable and adverse results and executable identities:

- [Integrated metadata/handle measurements](docs/performance-integrated.md).
- [Canonical metadata allocation diagnostic](docs/performance-metadata-compaction.md).
- [Persistent L2 local qualification, not passed](docs/performance-disk-cache.md).
- [Directory batching](docs/performance-directory-remainders.md),
  [metadata observation age](docs/performance-observation-age.md) and
  [reference permission freshness](docs/metadata-expiry-diagnosis.md).
- [Owned uploads](docs/performance-owned-uploads.md) and
  [historical cache-policy/mixed measurements](docs/performance-cache-policy.md).

[Next work](docs/next-work.md) lists actionable gaps. FUSE io_uring is an
[upstream watch](docs/fuse-io-uring-assessment.md); passthrough remains deferred.
Optional disk caching is under the separate qualification plan above.

## Project context

- [Project brief](docs/project-brief.md) and [agent rules](AGENTS.md).
- [Change history and reasons](docs/change-history.md), [PR context](docs/pr-context.md).
- [Backend/mount options](docs/backend-options.md) and [dependency decisions](docs/dependency-decisions.md).
- [Testing](docs/testing.md), [sealed read fixture](docs/immutable-read-dataset.md)
  and [distribution notices](docs/distribution.md).

Detailed results, generated graphs and execution journals belong in ignored
`benchmark-results/private/`, not source diffs. Tracked documentation keeps the
contract, confirmed mechanisms, verification scope and remaining gaps.
