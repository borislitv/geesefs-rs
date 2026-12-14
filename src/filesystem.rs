use std::{
    collections::BTreeMap,
    future::Future,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use crate::{
    backend::{Store, s3::ObjectHead},
    budget::{Block, Budget},
    config::{Config, PayloadBudgets},
    error::{Error, Result},
    inode::{Inode, State, file_type},
    metrics::{self, Stage},
    namespace::{MoveLease, Namespace, child},
    read,
    write::{self, MAX_IO},
};
use fuser::{FileAttr, FileType};
use futures_util::{
    FutureExt, StreamExt,
    future::{BoxFuture, Either, Shared, ready},
    stream::FuturesUnordered,
};
use tokio::sync::Semaphore;

mod disk;
mod listing;
mod lookup;
mod reader;

pub struct Filesystem {
    pub config: Arc<Config>,
    pub store: Arc<dyn Store>,
    pub namespace: Arc<Mutex<Namespace>>,
    inodes: Arc<crate::namespace::InodeIndex>,
    kernel_lookup_entries: std::sync::atomic::AtomicU64,
    pub ingress: Budget,
    metadata: crate::metadata_budget::MetadataBudget,
    data: Budget,
    disk: Arc<Mutex<DiskTier>>,
    disk_funding_bytes: usize,
    disk_read_bytes: std::sync::atomic::AtomicU64,
    disk_decisions: Arc<[std::sync::atomic::AtomicU64; 16]>,
    flush_lane: Budget,
    flushers: Arc<Semaphore>,
    upload_admission: write::UploadAdmission,
    metadata_slots: Arc<Semaphore>,
    cold_lookups: lookup::Flights,
    directory_pages: moka::sync::Cache<DirectoryPageKey, Arc<DirectoryPage>>,
    subtree_pages: moka::sync::Cache<(u64, String), Arc<SubtreePage>>,
    preloaded_directories:
        moka::sync::Cache<u64, Arc<(std::time::Instant, crate::metadata_budget::MetadataCharge)>>,
    closing: AtomicBool,
    read_metrics: crate::metrics::ReadMetrics,
    pub(crate) diagnostics: crate::metrics::Diagnostics,
}

struct DirectoryPage {
    metadata_charge: crate::metadata_budget::MetadataCharge,
    fetched: std::time::Instant,
    entries: Vec<DirEntry>,
}

type DirectoryPageKey = (u64, u64, String, usize);

struct DirectoryPageExpiry {
    ttl: Duration,
}

impl moka::Expiry<DirectoryPageKey, Arc<DirectoryPage>> for DirectoryPageExpiry {
    fn expire_after_create(
        &self,
        _key: &DirectoryPageKey,
        page: &Arc<DirectoryPage>,
        created_at: Instant,
    ) -> Option<Duration> {
        // Freshness starts at LIST/snapshot time, not cache insertion time.
        Some(
            self.ttl
                .saturating_sub(created_at.saturating_duration_since(page.fetched)),
        )
    }

    fn expire_after_update(
        &self,
        key: &DirectoryPageKey,
        page: &Arc<DirectoryPage>,
        updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        // A replacement has its own fetched time; reads retain the deadline
        // through Expiry's default expire_after_read implementation.
        self.expire_after_create(key, page, updated_at)
    }
}

// One bounded flat response, shared by the complete directories it covers.
// The namespace epoch invalidates speculative ranges on local name changes.
struct SubtreePage {
    _metadata_charge: crate::metadata_budget::MetadataCharge,
    fetched: Instant,
    objects: Vec<(crate::metadata_budget::SharedKey, DirectoryMetadata)>,
}

impl DirectoryPage {
    fn remaining(&self, after: &str) -> &[DirEntry] {
        let start = self
            .entries
            .partition_point(|entry| entry.name.as_str() <= after);
        &self.entries[start..]
    }

    fn remainder(&self, after: &str) -> Result<DirectoryRemainder> {
        Ok(DirectoryRemainder {
            entries: self
                .remaining(after)
                .iter()
                .map(|entry| entry.try_clone(self.metadata_charge.budget()))
                .collect::<Result<_>>()?,
            next_after: self
                .entries
                .last()
                .map(|entry| {
                    let name = entry.name.as_str().max(after);
                    let charge = self.metadata_charge.budget().charge(name.len())?;
                    Ok(crate::metadata_budget::MetadataString::new(
                        name.to_owned(),
                        charge,
                    ))
                })
                .transpose()?,
            inodes: Vec::new(),
        })
    }
}

struct DirectoryMetadata {
    _metadata_charge: crate::metadata_budget::MetadataCharge,
    directory: bool,
    head: Option<crate::backend::metadata::CachedRemote>,
    last_modified: Option<SystemTime>,
    key: Option<crate::metadata_budget::SharedKey>,
    known: bool,
    fetched: std::time::Instant,
}

impl DirectoryMetadata {
    fn try_clone(
        &self,
        budget: &crate::metadata_budget::MetadataBudget,
        key_len: usize,
    ) -> Result<Self> {
        Ok(Self {
            _metadata_charge: budget.charge(std::mem::size_of::<Self>() + key_len)?,
            directory: self.directory,
            head: self.head.clone(),
            last_modified: self.last_modified,
            key: self.key.clone(),
            known: self.known,
            fetched: self.fetched,
        })
    }
}

type DirectorySelection = BTreeMap<String, DirectoryMetadata>;

fn share_listed_owners(
    ns: &Namespace,
    key: &mut crate::metadata_budget::SharedKey,
    entry: &mut DirectoryMetadata,
) {
    if let Some(node) = ns.named(key) {
        let state = node.state.lock().unwrap();
        *key = state.key.clone();
        entry.key = Some(key.clone());
        if let (Some(cached), Some(listed)) = (&state.remote, &entry.head)
            && cached.size == listed.size
            && cached.etag == listed.etag
            && cached.metadata == listed.metadata
        {
            entry.head = Some(cached.clone());
        }
    }
}

struct DirectorySnapshot {
    node: Arc<Inode>,
    prefix: String,
    epoch: u64,
    fetched: std::time::Instant,
}

fn direct_directory_name(name: &str) -> bool {
    !name.is_empty() && !name.contains('/')
}

fn same_copy_metadata(expected: &ObjectHead, actual: &ObjectHead) -> bool {
    let left = &expected.properties;
    let right = &actual.properties;
    expected.size == actual.size
        && expected.metadata == actual.metadata
        && left.expires == right.expires
        && [
            &left.content_type,
            &left.content_encoding,
            &left.content_disposition,
            &left.content_language,
            &left.cache_control,
            &left.website_redirect_location,
        ] == [
            &right.content_type,
            &right.content_encoding,
            &right.content_disposition,
            &right.content_language,
            &right.cache_control,
            &right.website_redirect_location,
        ]
}

fn compact_copy_head(head: &mut ObjectHead) {
    // A response's spare parser capacity is not part of the copied generation.
    // Normalize it inside the pre-admitted COPY working set before retention.
    let mut metadata = std::collections::HashMap::with_capacity(head.metadata.len());
    for (mut key, mut value) in head.metadata.drain() {
        key.shrink_to_fit();
        value.shrink_to_fit();
        metadata.insert(key, value);
    }
    head.metadata = metadata;
    head.etag.shrink_to_fit();
    for value in [
        &mut head.properties.content_type,
        &mut head.properties.content_encoding,
        &mut head.properties.content_disposition,
        &mut head.properties.content_language,
        &mut head.properties.cache_control,
        &mut head.properties.website_redirect_location,
    ]
    .into_iter()
    .flatten()
    {
        value.shrink_to_fit();
    }
}

fn trim_directory_selection(selected: &mut DirectorySelection, limit: usize) {
    if selected.len() > limit {
        selected.pop_last();
    }
}

fn listed_object(
    mut object: crate::backend::extended_list::ListedObject,
    fetched: std::time::Instant,
    budget: &crate::metadata_budget::MetadataBudget,
) -> Result<(crate::metadata_budget::SharedKey, DirectoryMetadata)> {
    let mut charge = budget.charge_with(|| {
        std::mem::size_of::<DirectoryMetadata>()
            + 2 * object.key.capacity()
            + std::mem::size_of::<ObjectHead>()
            + 256
            + object.etag.as_ref().map_or(0, String::capacity)
            + object
                .metadata
                .as_ref()
                .map_or(0, crate::metadata_budget::encoding_bytes)
    })?;
    let known =
        object.metadata.is_some() && object.etag.as_ref().is_some_and(|etag| !etag.is_empty());
    let metadata = crate::backend::metadata::CachedMetadata::from_admitted(
        object.metadata.unwrap_or_default(),
        &mut charge,
    )?;
    let head = ObjectHead {
        size: object.size,
        etag: object.etag.unwrap_or_default(),
        last_modified: object
            .last_modified
            .and_then(|date| SystemTime::try_from(date).ok()),
        ..Default::default()
    };
    let directory = object.key.ends_with('/');
    object.key.truncate(object.key.trim_end_matches('/').len());
    let head = crate::backend::metadata::CachedRemote::from_admitted(head, metadata, &mut charge)?;
    let key_len = object.key.len();
    let key = crate::metadata_budget::SharedKey::from_admitted(object.key, &mut charge)?;
    charge.resize(budget.estimate(|| {
        std::mem::size_of::<DirectoryMetadata>() + key_len + crate::metadata_budget::LINKS
    }))?;
    Ok((
        key.clone(),
        DirectoryMetadata {
            _metadata_charge: charge,
            directory,
            head: Some(head),
            key: Some(key),
            last_modified: object
                .last_modified
                .and_then(|date| SystemTime::try_from(date).ok()),
            known,
            fetched,
        },
    ))
}

#[derive(Debug)]
pub struct DirEntry {
    pub ino: u64,
    pub name: crate::metadata_budget::MetadataString,
    pub kind: FileType,
}

impl DirEntry {
    fn try_clone(&self, budget: &crate::metadata_budget::MetadataBudget) -> Result<Self> {
        let charge = budget.charge(4 * std::mem::size_of::<Self>() + self.name.len())?;
        Ok(Self {
            ino: self.ino,
            name: crate::metadata_budget::MetadataString::new(
                self.name.as_str().to_owned(),
                charge,
            ),
            kind: self.kind,
        })
    }
}

pub struct DirectoryRemainder {
    pub entries: Vec<DirEntry>,
    /// An exhausted page still advances; only a backend EOF has no next name.
    pub next_after: Option<crate::metadata_budget::MetadataString>,
    // Only the active remainder owns its pending inodes. Cached pages keep
    // numeric identities, so consuming a frame never pins a TTL's whole tree.
    inodes: Vec<Arc<Inode>>,
}

/// An open file retains its inode until the last admitted user releases it.
pub struct OpenFile {
    fs: Arc<Filesystem>,
    node: Arc<Inode>,
    pattern: Mutex<read::Pattern>,
}

impl OpenFile {
    pub fn ino(&self) -> u64 {
        self.node.ino
    }

    pub async fn read(&self, offset: u64, length: usize) -> Result<Block> {
        Ok(self
            .fs
            .read_inner(
                self.node.ino,
                offset,
                length,
                false,
                Some(&self.pattern),
                &mut None::<fn(Result<Block>)>,
            )
            .await?
            .expect("a read without early publication retains its result"))
    }

    pub async fn read_reply_data(
        &self,
        offset: u64,
        length: usize,
        ready: impl FnOnce(Result<&[u8]>) + Send,
    ) -> Option<Error> {
        self.fs
            .read_reply_data_with_pattern(self.node.ino, offset, length, Some(&self.pattern), ready)
            .await
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        let mut state = self.node.state.lock().unwrap();
        state.opens -= 1;
    }
}

/// Effective owner budgets, not RSS or allocator measurements. Clean payload
/// lives only in active reads and their replies; the flush lane is writer-only.
#[derive(Debug, serde::Serialize)]
pub struct EffectiveBudgets {
    pub payload_limit_bytes: usize,
    pub data_shared_bytes: usize,
    pub disk_cache_funding_bytes: usize,
    pub ingress_bytes: usize,
    pub flush_bytes: usize,
    pub data_used_bytes: usize,
    pub ingress_used_bytes: usize,
    pub flush_used_bytes: usize,
    pub requested_read_ahead_bytes: usize,
    pub requested_small_window_bytes: usize,
    pub requested_large_window_bytes: usize,
    pub max_effective_window_bytes: usize,
    pub max_overlay_window_bytes: usize,
    pub read_parallel_chunk_bytes: usize,
    pub upload_chunk_bytes: usize,
    pub max_read_tasks_per_window: usize,
    pub max_request_tasks: usize,
    pub max_flush_operations: usize,
    pub single_part_limit_bytes: u64,
    pub max_object_bytes: u64,
    pub negative_entries_per_directory: usize,
    pub max_parallel_parts_per_file: usize,
    pub max_upload_requests: usize,
    pub max_copy_requests: usize,
    pub max_queued_upload_jobs: usize,
    pub max_metadata_resolution_jobs: usize,
    pub metadata_resolution_jobs_in_use: usize,
}

type DiskStartup = Shared<BoxFuture<'static, std::result::Result<(), Arc<str>>>>;

struct DiskTier {
    namespace: Option<[u8; 32]>,
    bypass: Option<crate::backend::cache_scope::CacheBypass>,
    status: Option<crate::disk_cache::DiskCacheStatus>,
    cache: Option<crate::disk_cache::DiskCache>,
    attaching: bool,
    deferred: Option<crate::disk_cache::FundedPreparedDiskCache>,
    startup: Option<DiskStartup>,
    closing: bool,
}

impl Drop for DiskTier {
    fn drop(&mut self) {
        if let Some(deferred) = self.deferred.take() {
            deferred.close();
        }
    }
}

pub fn not_found(error: &Error) -> bool {
    matches!(error, Error::Fs(code) if *code == libc::ENOENT)
        || matches!(error, Error::Backend { code,.. } if matches!(code.as_str(), "NotFound"|"NoSuchKey"|"404"))
}

impl Filesystem {
    fn lock_namespace(&self) -> metrics::NamespaceGuard<'_, Namespace> {
        metrics::namespace_lock(&self.namespace, &self.diagnostics)
    }

    fn again(&self, reason: &'static str) -> Error {
        self.diagnostics.event(reason);
        if let Some(trace) = metrics::context() {
            trace.again(reason);
        }
        Error::Fs(libc::EAGAIN)
    }
    /// Constant-time observations; no inode walk, storage I/O or cache refresh.
    pub(crate) fn metrics_snapshot(&self) -> crate::metrics::Snapshot {
        let namespace = self.namespace.try_lock().ok().map(|ns| {
            (
                ns.nodes.len(),
                ns.names.len(),
                ns.evictions,
                ns.capacity_failures,
            )
        });
        crate::metrics::Snapshot {
            namespace,
            kernel_lookup_entries: self.kernel_lookup_entries.load(Ordering::Relaxed),
            entry_limit: self.config.entry_limit,
            lanes: [
                ("data", self.data.used(), self.data.limit()),
                ("ingress", self.ingress.used(), self.ingress.limit()),
                ("flush", self.flush_lane.used(), self.flush_lane.limit()),
            ],
            reads: self.read_metrics.clone(),
        }
    }

    pub fn effective_budgets(&self) -> EffectiveBudgets {
        let mut window = self
            .data
            .limit()
            .saturating_sub(self.disk_funding_bytes)
            .saturating_sub(MAX_IO)
            .min(u32::MAX as usize - MAX_IO);
        if self.disk_funding_bytes > 0 {
            // Source/disk output plus caller-funded queue bookkeeping, including
            // alignment at both ends. Reserve the fixed gap-pipeline pool from
            // this same data ceiling, not by increasing payload or L2 funding.
            let block = read::READ_BLOCK_BYTES;
            let wait = crate::disk_cache::READ_WAIT_BYTES;
            let without_pipeline =
                window.saturating_sub(2 * (block + wait)) / (2 * block + wait) * block;
            window = window
                .saturating_sub(
                    self.disk_gap_pipeline_bytes(without_pipeline.saturating_add(2 * block)),
                )
                .saturating_sub(2 * (block + wait))
                / (2 * block + wait)
                * block;
        }
        EffectiveBudgets {
            payload_limit_bytes: self.ingress.limit() + self.data.limit() + self.flush_lane.limit(),
            data_shared_bytes: self.data.limit(),
            disk_cache_funding_bytes: self.disk_funding_bytes,
            ingress_bytes: self.ingress.limit(),
            flush_bytes: self.flush_lane.limit(),
            data_used_bytes: self.data.used(),
            ingress_used_bytes: self.ingress.used(),
            flush_used_bytes: self.flush_lane.used(),
            requested_read_ahead_bytes: self.config.read_ahead * 1024,
            requested_small_window_bytes: self.config.read_ahead_small * 1024,
            requested_large_window_bytes: self.config.read_ahead_large * 1024,
            max_effective_window_bytes: window,
            max_overlay_window_bytes: window / 2,
            read_parallel_chunk_bytes: (self.config.read_ahead_parallel * 1024)
                .max(if self.disk_funding_bytes > 0 {
                    read::READ_BLOCK_BYTES
                } else {
                    1
                })
                .min(window),
            upload_chunk_bytes: crate::upload_body::CHUNK_SIZE,
            max_read_tasks_per_window: self.config.max_requests,
            max_request_tasks: self.config.max_requests,
            max_flush_operations: self.config.max_flushers,
            single_part_limit_bytes: self.config.single_part.max(5) * 1024 * 1024,
            max_object_bytes: self.config.part_sizes.max_size(),
            negative_entries_per_directory: self.config.negative_lookup_cache_size,
            max_parallel_parts_per_file: self.config.max_parallel_parts,
            max_upload_requests: self.config.max_flushers,
            max_copy_requests: self.config.max_parallel_copy,
            max_queued_upload_jobs: self.config.max_requests,
            max_metadata_resolution_jobs: self.config.max_requests,
            metadata_resolution_jobs_in_use: self.config.max_requests
                - self.metadata_slots.available_permits(),
        }
    }

    fn disk_gap_pipeline_bytes(&self, coverage: usize) -> usize {
        // L2 chunks end on block boundaries and are at least one block apart.
        // A small window cannot instantiate every configured request slot.
        self.config
            .max_requests
            .min(coverage.div_ceil(read::READ_BLOCK_BYTES))
            * read::GAP_PIPELINE_BYTES
    }

    pub fn metadata_usage(&self) -> crate::metadata_budget::MetadataUsage {
        self.metadata.usage()
    }

    pub(crate) fn charge_metadata(
        &self,
        bytes: usize,
    ) -> Result<crate::metadata_budget::MetadataCharge> {
        self.metadata.charge(bytes)
    }
    pub(crate) fn metadata_enabled(&self) -> bool {
        self.metadata.enabled()
    }

    async fn admit_metadata(
        &self,
        bytes: usize,
        new_inode: bool,
    ) -> Result<crate::metadata_budget::MetadataCharge> {
        let mut cleared = false;
        let mut reclaim_scan = crate::namespace::ReclaimScan::default();
        let deadline = Instant::now() + self.config.request_timeout;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout("metadata admission"));
            }
            let byte_pressure = match self.try_charge_metadata(bytes, new_inode) {
                Ok(Some(charge)) => return Ok(charge),
                Ok(None) => false,
                Err(_) => true,
            };
            // Count-only reclamation must retain cached listing backings. Drop
            // them only when their byte charges actually prevent admission.
            if !cleared && byte_pressure {
                self.directory_pages.invalidate_all();
                self.subtree_pages.invalidate_all();
                self.preloaded_directories.invalidate_all();
                self.directory_pages.run_pending_tasks();
                self.subtree_pages.run_pending_tasks();
                self.preloaded_directories.run_pending_tasks();
                cleared = true;
                continue;
            }
            let reclaimed = self.reclaim_metadata(&mut reclaim_scan, new_inode);
            match reclaimed {
                crate::namespace::Reclaim::Exhausted => return Err(Error::Fs(libc::ENOMEM)),
                crate::namespace::Reclaim::More | crate::namespace::Reclaim::Removed => {
                    tokio::task::yield_now().await
                }
            }
        }
    }

    fn try_charge_metadata(
        &self,
        bytes: usize,
        new_inode: bool,
    ) -> Result<Option<crate::metadata_budget::MetadataCharge>> {
        let charge = self.metadata.charge(bytes)?;
        if new_inode && self.lock_namespace().count_full() {
            return Ok(None);
        }
        Ok(Some(charge))
    }

    fn reclaim_metadata(
        &self,
        scan: &mut crate::namespace::ReclaimScan,
        new_inode: bool,
    ) -> crate::namespace::Reclaim {
        let mut ns = self.lock_namespace();
        let reclaimed = ns.reclaim_batch(scan);
        if matches!(reclaimed, crate::namespace::Reclaim::Exhausted) && new_inode && ns.count_full()
        {
            ns.capacity_failures += 1;
        }
        reclaimed
    }
    // A failed/cancelled directory move may already have drained source keys.
    // Keep mutators from resurrecting them until that bounded move is retried.
    fn pending_rename(ns: &Namespace, key: &str, except: Option<u64>) -> bool {
        key.match_indices('/')
            .map(|(end, _)| end)
            .chain(std::iter::once(key.len()))
            .any(|end| {
                ns.pending_moves
                    .get(&key[..end])
                    .is_some_and(|ino| Some(*ino) != except)
            })
    }
    pub fn new(config: Config, store: Arc<dyn Store>) -> Result<Arc<Self>> {
        config.validate()?;
        let PayloadBudgets {
            data_bytes,
            ingress_bytes,
            flush_bytes,
        } = config.payload_budgets()?;
        let disk_config = config.disk_cache_config()?;
        let scope = if disk_config.is_some() {
            Some(store.persistent_cache_scope()?)
        } else {
            None
        };
        let disk_namespace = scope.and_then(|scope| scope.namespace());
        let bypass = match scope {
            Some(crate::backend::cache_scope::CacheScope::Bypass(reason)) => Some(reason),
            _ => None,
        };
        let disk_funding_bytes = if disk_namespace.is_some() {
            crate::disk_cache::Funding::derive(disk_config.as_ref().unwrap().max_bytes, data_bytes)?
                .required_bytes
        } else {
            0
        };
        let config = Arc::new(config);
        let metadata = crate::metadata_budget::MetadataBudget::new(config.metadata_limit)?;
        let root = Inode::try_new(1, "".into(), true, None, &config, &metadata)?;
        root.state.lock().unwrap().lookups = 1;
        let namespace = Namespace::new(root, config.entry_limit as usize);
        let diagnostics = store
            .diagnostics()
            .filter(crate::metrics::Diagnostics::enabled)
            .unwrap_or_else(|| {
                crate::metrics::Diagnostics::new(
                    config.metrics_listen.is_some() && !config.no_diagnostics,
                    config.diagnostic_log_level,
                )
            });
        Ok(Arc::new(Self {
            inodes: namespace.inodes.clone(),
            kernel_lookup_entries: std::sync::atomic::AtomicU64::new(1),
            namespace: Arc::new(Mutex::new(namespace)),
            ingress: if ingress_bytes == 0 {
                Budget::disabled()
            } else {
                Budget::new(ingress_bytes)?
            },
            metadata,
            data: Budget::new(data_bytes)?,
            disk: Arc::new(Mutex::new(DiskTier {
                namespace: disk_namespace,
                bypass,
                status: None,
                cache: None,
                attaching: false,
                deferred: None,
                startup: None,
                closing: false,
            })),
            disk_funding_bytes,
            disk_read_bytes: std::sync::atomic::AtomicU64::new(0),
            disk_decisions: Arc::new(std::array::from_fn(|_| {
                std::sync::atomic::AtomicU64::new(0)
            })),
            flush_lane: Budget::new(flush_bytes)?,
            flushers: Arc::new(Semaphore::new(config.max_flushers)),
            upload_admission: write::UploadAdmission::new(&config),
            metadata_slots: Arc::new(Semaphore::new(config.max_requests)),
            cold_lookups: lookup::Flights::default(),
            directory_pages: moka::sync::Cache::builder()
                .max_capacity(config.entry_limit)
                .weigher(|_, page: &Arc<DirectoryPage>| page.entries.len().max(1) as u32)
                .expire_after(DirectoryPageExpiry {
                    ttl: config.stat_cache_ttl,
                })
                .build(),
            subtree_pages: moka::sync::Cache::builder()
                .max_capacity(config.entry_limit)
                .weigher(|_, page: &Arc<SubtreePage>| page.objects.len().max(1) as u32)
                .time_to_live(config.stat_cache_ttl.max(Duration::from_nanos(1)))
                .build(),
            preloaded_directories: moka::sync::Cache::new(config.entry_limit),
            closing: AtomicBool::new(false),
            read_metrics: crate::metrics::ReadMetrics::default(),
            diagnostics,
            config,
            store,
        }))
    }

    pub fn node(&self, ino: u64) -> Result<Arc<Inode>> {
        self.inodes
            .pin()
            .get(&ino)
            .and_then(std::sync::Weak::upgrade)
            .ok_or(Error::Fs(libc::ENOENT))
    }

    pub fn check_write(&self) -> Result<()> {
        if self.config.read_only() {
            return Err(Error::Fs(libc::EROFS));
        }
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    fn child_key(&self, parent: u64, name: &str) -> Result<String> {
        let parent = self.node(parent)?;
        let state = parent.state.lock().unwrap();
        if state.deleted {
            return Err(Error::Fs(libc::ENOENT));
        }
        if file_type(state.mode) != FileType::Directory {
            return Err(Error::Fs(libc::ENOTDIR));
        }
        child(&state.key, name)
    }

    pub fn forget(&self, ino: u64, count: u64) {
        if let Ok(node) = self.node(ino) {
            let mut s = node.state.lock().unwrap();
            let was_referenced = s.lookups != 0;
            s.lookups = s.lookups.saturating_sub(count);
            if was_referenced && s.lookups == 0 {
                self.kernel_lookup_entries.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Refresh getattr/fstat by stable inode identity, never by a possibly
    /// replaced name. Root is synthetic; implicit directories are checked by
    /// LIST, not by assuming a marker exists. Dirty attributes remain local.
    pub async fn refresh_inode_if_expired(&self, ino: u64) -> Result<Arc<Inode>> {
        self.prepare_inode_refresh(ino).await?.await
    }

    /// Admit before creating network jobs, but never queue fresh attributes
    /// behind unrelated metadata I/O. The caller owns and cancels the future.
    pub(crate) async fn prepare_inode_refresh(
        &self,
        ino: u64,
    ) -> Result<impl Future<Output = Result<Arc<Inode>>> + Send + '_> {
        let started = std::time::Instant::now();
        let node = self.node(ino)?;
        let (key, directory, remote, version, epoch, list_only, snapshot_charge) = {
            let ns = self.lock_namespace();
            let s = node.state.lock().unwrap();
            if s.deleted {
                return Err(Error::Fs(libc::ENOENT));
            }
            if ino == 1 {
                return Ok(Either::Left(ready(Ok(node.clone()))));
            }
            if ns.is_moving(&s.key) || ns.is_deleting(&s.key) {
                return Err(self.again("refresh_binding_busy"));
            }
            if s.version > s.durable
                || s.rename_target.is_some()
                || s.data_key.is_some()
                || s.metadata_known && s.fetched.elapsed() < self.config.stat_cache_ttl
            {
                return Ok(Either::Left(ready(Ok(node.clone()))));
            }
            let directory = file_type(s.mode) == FileType::Directory;
            if directory && ns.has_dirty_descendants(&s.key) {
                return Ok(Either::Left(ready(Ok(node.clone()))));
            }
            let snapshot_charge = self
                .metadata
                .charge(s.key.len() + s.remote.as_ref().map_or(0, |head| head.etag.len()))?;
            (
                s.key.clone(),
                directory,
                s.remote.as_ref().map(|head| head.etag.clone()),
                s.version,
                ns.epoch,
                directory && self.config.no_dir_object,
                snapshot_charge,
            )
        };
        let permit = self.metadata_permit().await?;
        Ok(Either::Right(async move {
            let _permit = permit;
            let _snapshot_charge = snapshot_charge;
            // An implicit directory may acquire a marker with authoritative metadata.
            // Skip its HEAD only when directory objects are explicitly disabled.
            let fetched = if list_only {
                let page = self.store.list(&format!("{key}/"), Some("/"), None).await;
                match page {
                    Ok(page) if !page.objects.is_empty() || !page.common_prefixes.is_empty() => {
                        Ok(None)
                    }
                    Ok(_) => Err(Error::Fs(libc::ENOENT)),
                    Err(e) => Err(e),
                }
            } else {
                match self
                    .store
                    .head(&if directory {
                        format!("{key}/")
                    } else {
                        key.to_string()
                    })
                    .await
                {
                    Ok(head) => Ok(Some(head)),
                    Err(error)
                        if directory && not_found(&error) && !self.config.no_implicit_dir =>
                    {
                        match self.store.list(&format!("{key}/"), Some("/"), None).await {
                            Ok(page)
                                if !page.objects.is_empty() || !page.common_prefixes.is_empty() =>
                            {
                                Ok(None)
                            }
                            Ok(_) => Err(Error::Fs(libc::ENOENT)),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                }
            };
            let charge = if let Ok(head) = &fetched {
                Some(
                    self.admit_metadata(
                        if self.metadata.enabled() {
                            Inode::metadata_estimate(&key, head.as_ref())
                        } else {
                            0
                        },
                        false,
                    )
                    .await?,
                )
            } else {
                None
            };
            let mut ns = self.lock_namespace();
            let mut s = node.state.lock().unwrap();
            if s.deleted
                || s.key != key
                || ns.names.get(&key) != Some(&ino)
                || ns.is_moving(&key)
                || ns.is_deleting(&key)
            {
                return Err(self.again("refresh_binding_changed"));
            }
            if s.version != version
                || s.remote.as_ref().map(|h| &h.etag) != remote.as_ref()
                || !s.can_replace_metadata(started)
                || directory && ns.has_dirty_descendants(&key)
            {
                return Ok(node.clone());
            }
            if directory && ns.epoch != epoch && fetched.as_ref().is_err_and(not_found) {
                return Err(self.again("refresh_directory_changed"));
            }
            match fetched {
                Ok(head) => {
                    let mut fresh = Inode::new_admitted(
                        ino,
                        key.to_string(),
                        directory,
                        head,
                        &self.config,
                        charge.expect("successful refresh admission"),
                    )?
                    .state
                    .into_inner()
                    .unwrap();
                    fresh.fetched = started;
                    s.replace_metadata(fresh)?;
                }
                Err(error) if not_found(&error) => {
                    s.deleted = true;
                    ns.names.remove(&key);
                    ns.changed(&key);
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
            drop(s);
            Ok(node)
        }))
    }
    pub(crate) fn namespace_pressure(&self) -> bool {
        let limit = self.config.entry_limit;
        let headroom = (limit / 2).min(
            (self.config.max_requests * crate::backend::extended_list::MAX_PAGE_ENTRIES * 2) as u64,
        );
        self.kernel_lookup_entries.load(Ordering::Relaxed) >= limit - headroom
    }

    pub fn reference(&self, node: &Inode) {
        let mut state = node.state.lock().unwrap();
        if state.lookups == 0 {
            self.kernel_lookup_entries.fetch_add(1, Ordering::Relaxed);
        }
        state.lookups += 1;
    }

    pub fn parent_ino(&self, ino: u64) -> u64 {
        let Ok(node) = self.node(ino) else {
            return 1;
        };
        let key = node.state.lock().unwrap().key.clone();
        let parent = key.rsplit_once('/').map_or("", |(parent, _)| parent);
        self.lock_namespace()
            .named(parent)
            .map_or(1, |node| node.ino)
    }

    pub fn open(&self, ino: u64, writable: bool) -> Result<()> {
        if writable {
            self.check_write()?;
        }
        let node = self.node(ino)?;
        let mut state = node.state.lock().unwrap();
        if state.deleted {
            return Err(Error::Fs(libc::ENOENT));
        }
        if state.opens == 0 {
            *node.pattern.lock().unwrap() = read::Pattern::default();
        }
        state.opens += 1;
        Ok(())
    }

    pub fn release(&self, ino: u64) {
        if let Ok(node) = self.node(ino) {
            let mut state = node.state.lock().unwrap();
            state.opens = state.opens.saturating_sub(1);
        }
    }

    pub fn open_file(self: &Arc<Self>, ino: u64, writable: bool) -> Result<Arc<OpenFile>> {
        let node = self.node(ino)?;
        if node.attr().kind == FileType::Directory {
            return Err(Error::Fs(libc::EISDIR));
        }
        self.open(ino, writable)?;
        Ok(Arc::new(OpenFile {
            fs: self.clone(),
            node,
            pattern: Mutex::new(read::Pattern::default()),
        }))
    }

    pub async fn create(
        &self,
        parent: u64,
        name: &str,
        mode: u32,
        target: Option<&[u8]>,
        rdev: u32,
    ) -> Result<Arc<Inode>> {
        self.create_inner(parent, name, mode, target, rdev, None)
            .await
    }

    async fn create_inner(
        &self,
        parent: u64,
        name: &str,
        mode: u32,
        target: Option<&[u8]>,
        rdev: u32,
        identity: Option<(u32, u32)>,
    ) -> Result<Arc<Inode>> {
        self.check_write()?;
        let key = self.child_key(parent, name)?;
        match self.lookup_inner(parent, name, false).await {
            Ok(_) => return Err(Error::Fs(libc::EEXIST)),
            Err(error) if not_found(&error) => {}
            Err(error) => return Err(error),
        }
        let directory = mode & libc::S_IFMT == libc::S_IFDIR;
        let charge = self
            .admit_metadata(Inode::metadata_estimate(&key, None), true)
            .await?;
        let mut candidate =
            Inode::new_admitted(0, key.clone(), directory, None, &self.config, charge)?;
        {
            let mut state = candidate.state.lock().unwrap();
            state.admit_metadata(target.map_or(0, |value| {
                value.len()
                    + self.config.symlink_attr.len()
                    + std::mem::size_of::<(String, Vec<u8>)>()
                    + crate::metadata_budget::LINKS
            }))?;
            state.mode = mode;
            state.rdev = rdev;
            state.version = 1;
            if self.config.enable_perms
                && let Some((uid, gid)) = identity
            {
                state.uid = uid;
                state.gid = gid;
                state.version += 1;
            }
            if let Some(target) = target {
                state
                    .metadata
                    .try_insert(&self.config.symlink_attr, target)?;
            }
            state.settle_metadata();
            self.prepare_metadata(&mut state)?;
        }
        let mut ns = self.lock_namespace();
        {
            let p = ns.get(parent)?;
            let s = p.state.lock().unwrap();
            if s.deleted
                || ns.names.get(&s.key) != Some(&parent)
                || s.rename_target.is_some()
                || child(&s.key, name)? != key
            {
                return Err(Error::Fs(libc::ENOENT));
            }
        }
        if ns.is_moving(&key) || ns.is_deleting(&key) || Self::pending_rename(&ns, &key, None) {
            return Err(self.again("create_binding_busy"));
        }
        if ns.named(&key).is_some() {
            return Err(Error::Fs(libc::EEXIST));
        }
        let node = ns.try_install(&key, |ino| {
            candidate.ino = ino;
            Ok(candidate)
        })?;
        ns.remove_tombstone(&key);
        ns.changed(&key);
        ns.get(parent)?
            .state
            .lock()
            .unwrap()
            .negative_lookups
            .remove(name);
        {
            let state = node.state.lock().unwrap();
            ns.track_dirty(node.ino, &state);
        }
        Ok(node)
    }

    /// FUSE creation passes the request identity only with enable-perms, as the
    /// reference's CreateFile/MkDir/CreateSymlink SetAttributes calls do. There is
    /// no userspace setgid-parent inheritance in that contract.
    pub async fn create_with_identity(
        &self,
        parent: u64,
        name: &str,
        mode: u32,
        target: Option<&[u8]>,
        rdev: u32,
        identity: (u32, u32),
    ) -> Result<Arc<Inode>> {
        self.create_inner(parent, name, mode, target, rdev, Some(identity))
            .await
    }

    async fn admit(&self, size: usize) -> Result<crate::budget::Reservation> {
        match self.data.try_reserve(size) {
            Ok(reservation) => Ok(reservation),
            Err(Error::Fs(code)) if code == libc::ENOMEM => {
                return metrics::observe(
                    &self.diagnostics,
                    Stage::PayloadAdmission,
                    self.admit_pressured(size),
                )
                .await;
            }
            Err(error) => Err(error),
        }
    }

    async fn admit_pressured(&self, size: usize) -> Result<crate::budget::Reservation> {
        if self.config.use_enomem {
            return self.data.try_reserve(size);
        }
        self.flush_all().await?;
        // Active readers and writer extents retain their actual owners. FIFO
        // reservation wakes on their release; no cache eviction/loan sweep.
        tokio::time::timeout(Duration::from_secs(30), self.data.reserve(size))
            .await
            .map_err(|_| Error::Timeout("payload admission"))?
    }

    pub async fn write(&self, ino: u64, offset: u64, bytes: &[u8]) -> Result<usize> {
        self.check_write()?;
        if bytes.len() > MAX_IO {
            return Err(Error::Fs(libc::EINVAL));
        }
        if offset
            .checked_add(bytes.len() as u64)
            .is_none_or(|end| end > self.config.part_sizes.max_size())
        {
            return Err(Error::Fs(libc::EFBIG));
        }
        let node = self.node(ino)?;
        if file_type(node.state.lock().unwrap().mode) != FileType::RegularFile {
            return Err(Error::Fs(libc::EINVAL));
        }
        let reservation = self.admit(bytes.len()).await?;
        let block = reservation.copy(bytes)?;
        let mut ns = self.lock_namespace();
        let mut state = node.state.lock().unwrap();
        if ns.is_moving(&state.key) || ns.is_deleting(&state.key) {
            return Err(self.again("write_binding_busy"));
        }
        write::insert_extent(&mut state, offset, block)?;
        ns.track_dirty(node.ino, &state);
        Ok(bytes.len())
    }

    pub fn truncate(&self, ino: u64, size: u64) -> Result<()> {
        self.check_write()?;
        if size > self.config.part_sizes.max_size() {
            return Err(Error::Fs(libc::EFBIG));
        }
        let node = self.node(ino)?;
        let mut ns = self.lock_namespace();
        let mut state = node.state.lock().unwrap();
        if ns.is_moving(&state.key) || ns.is_deleting(&state.key) {
            return Err(self.again("truncate_binding_busy"));
        }
        if file_type(state.mode) != FileType::RegularFile {
            return Err(Error::Fs(libc::EINVAL));
        }
        let result = write::truncate(&mut state, size);
        ns.track_dirty(node.ino, &state);
        result
    }

    fn prepare_metadata(&self, state: &mut State) -> Result<()> {
        write::prepare_metadata(&self.config, state)
    }

    pub async fn fsync(&self, ino: u64) -> Result<()> {
        let node = self.node(ino)?;
        let _gate = node.flush.lock().await;
        let key = node.state.lock().unwrap().key.clone();
        let busy = {
            let ns = self.lock_namespace();
            ns.is_moving(&key) || ns.is_deleting(&key) || Self::pending_rename(&ns, &key, None)
        };
        if busy {
            return Err(self.again("fsync_binding_busy"));
        }
        self.flush_node_locked(&node).await
    }

    async fn flush_node_locked(&self, node: &Inode) -> Result<()> {
        self.flush_node_locked_before(node, None).await
    }

    async fn flush_node_locked_before(
        &self,
        node: &Inode,
        before: Option<&mut write::BeforeMutation<'_>>,
    ) -> Result<()> {
        let result = self.commit_node_locked(node, before).await;
        let mut ns = self.lock_namespace();
        let state = node.state.lock().unwrap();
        ns.track_dirty(node.ino, &state);
        result
    }

    async fn commit_node_locked(
        &self,
        node: &Inode,
        before: Option<&mut write::BeforeMutation<'_>>,
    ) -> Result<()> {
        {
            let mut state = node.state.lock().unwrap();
            if state.deleted {
                return Err(Error::Fs(libc::ENOENT));
            }
            // A durability barrier with no pending generation owns no upload
            // work and must not reclaim the read cache's idle flush capacity.
            if state.version == state.durable {
                return Ok(());
            }
            if self.config.no_dir_object && file_type(state.mode) == FileType::Directory {
                state.durable = state.version;
                return Ok(());
            }
        }
        let flusher = self
            .flushers
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Cancelled)?;
        write::flush_locked_before(
            &self.store,
            node,
            &self.flush_lane,
            flusher,
            &self.config,
            &self.upload_admission,
            before,
        )
        .await
    }

    pub async fn flush_all(&self) -> Result<()> {
        self.reconcile_pending_deletes().await?;
        // Cost follows pending writes, never the clean namespace cardinality.
        let nodes = self.lock_namespace().dirty_nodes();
        for node in nodes {
            self.fsync(node.ino).await?;
        }
        Ok(())
    }

    pub async fn unlink(&self, parent: u64, name: &str, directory: bool) -> Result<()> {
        self.check_write()?;
        let key = self.child_key(parent, name)?;
        let pending = {
            let ns = self.lock_namespace();
            ns.pending_deletes
                .get(&key)
                .and_then(|ino| ns.nodes.get(ino))
                .cloned()
        };
        let node = match pending {
            Some(node) => node,
            None => self.lookup_inner(parent, name, false).await?,
        };
        if (node.attr().kind == FileType::Directory) != directory {
            return Err(Error::Fs(if directory {
                libc::ENOTDIR
            } else {
                libc::EISDIR
            }));
        }
        self.unlink_node(node, key, directory, Some((parent, name)))
            .await
    }

    /// Resolve owned ambiguous DELETEs before shutdown/retry. The retained name
    /// binding excludes recreation; only the original inode can complete it.
    pub async fn reconcile_pending_deletes(&self) -> Result<()> {
        let pending: Vec<_> = {
            let ns = self.lock_namespace();
            ns.pending_deletes
                .iter()
                .map(|(key, ino)| Ok((key.clone(), ns.get(*ino)?)))
                .collect::<Result<_>>()?
        };
        for (key, node) in pending {
            let directory = node.attr().kind == FileType::Directory;
            self.unlink_node(node, key, directory, None).await?;
        }
        Ok(())
    }

    async fn unlink_node(
        &self,
        node: Arc<Inode>,
        key: String,
        directory: bool,
        parent: Option<(u64, &str)>,
    ) -> Result<()> {
        let _gate = node.flush.lock().await;
        {
            let ns = self.lock_namespace();
            let state = node.state.lock().unwrap();
            if state.deleted
                || state.key != key
                || ns.names.get(key.as_str()) != Some(&node.ino)
                || Self::pending_rename(&ns, &key, None)
            {
                return Err(Error::Fs(libc::ENOENT));
            }
        }
        let _reservation = MoveLease::begin_delete(&self.namespace, key.clone(), node.ino)?;
        {
            let ns = self.lock_namespace();
            let state = node.state.lock().unwrap();
            if state.deleted || state.key != key || ns.names.get(key.as_str()) != Some(&node.ino) {
                return Err(Error::Fs(libc::ENOENT));
            }
            if let Some((parent, name)) = parent {
                let parent = ns.get(parent)?;
                let parent = parent.state.lock().unwrap();
                if parent.deleted || child(&parent.key, name)? != key {
                    return Err(Error::Fs(libc::ENOENT));
                }
            }
        }
        // An emptiness probe publishes no dirent types and holds this prefix's
        // reservation; it must not recursively look up children through that lease.
        if directory
            && !self
                .directory_chunk_inner(node.ino, "", 1, false, "")
                .await?
                .entries
                .is_empty()
        {
            return Err(Error::Fs(libc::ENOTEMPTY));
        }
        {
            let mut ns = self.lock_namespace();
            ns.begin_pending_delete(&key, node.ino)?;
        }
        let remote_key = if directory {
            format!("{key}/")
        } else {
            key.clone()
        };
        // Cancellation and ambiguous errors leave a bounded pending record, not
        // an irreversibly hidden/deleted dirty inode. Retrying unlink reconciles
        // the idempotent DELETE while recreation and conflicting moves stay out.
        if let Err(error) = self.store.delete(&remote_key).await {
            // A modeled rejection is not an ambiguous applied DELETE. Restore
            // ordinary lookup on authorization/validation failures only.
            if matches!(&error,Error::Backend{code,..} if matches!(code.as_str(),"AccessDenied"|"InvalidAccessKeyId"|"SignatureDoesNotMatch"|"InvalidArgument"|"InvalidRequest"))
            {
                let mut ns = self.lock_namespace();
                ns.remove_pending_delete(&key);
                ns.remove_tombstone(&key);
                ns.changed(&key);
            }
            return Err(error);
        }
        let mut ns = self.lock_namespace();
        ns.remove_pending_delete(&key);
        ns.names.remove(key.as_str());
        ns.changed(&key);
        let mut state = node.state.lock().unwrap();
        state.deleted = true;
        if let Some(writer) = state.writer.as_deref_mut() {
            writer.extents.clear();
        }
        state.durable = state.version;
        ns.track_dirty(node.ino, &state);
        Ok(())
    }

    pub async fn rename(
        &self,
        parent: u64,
        name: &str,
        newparent: u64,
        newname: &str,
    ) -> Result<()> {
        self.check_write()?;
        let source = self.lookup_inner(parent, name, false).await?;
        let destination = self.child_key(newparent, newname)?;
        let old = source.state.lock().unwrap().key.clone();
        {
            let ns = self.lock_namespace();
            if Self::pending_rename(&ns, &old, Some(source.ino))
                || Self::pending_rename(&ns, &destination, Some(source.ino))
                || [old.as_str(), destination.as_str()].into_iter().any(|key| {
                    let prefix = format!("{key}/");
                    ns.pending_moves
                        .range(prefix.clone()..)
                        .take_while(|(key, _)| key.starts_with(&prefix))
                        .any(|(_, ino)| *ino != source.ino)
                })
            {
                return Err(Error::Fs(libc::EBUSY));
            }
        }
        if old == destination {
            return Ok(());
        }
        if destination.starts_with(&format!("{old}/")) {
            return Err(Error::Fs(libc::EINVAL));
        }
        let directory = source.attr().kind == FileType::Directory;
        let retry =
            source.state.lock().unwrap().rename_target.as_deref() == Some(destination.as_str());
        let target = match self.lookup_inner(newparent, newname, false).await {
            Ok(target) => {
                if (target.attr().kind == FileType::Directory) != directory {
                    return Err(Error::Fs(if directory {
                        libc::ENOTDIR
                    } else {
                        libc::EISDIR
                    }));
                }
                if directory && !retry && !self.directory_chunk(target.ino, "", 1).await?.is_empty()
                {
                    return Err(Error::Fs(libc::ENOTEMPTY));
                }
                Some(target)
            }
            Err(error) if not_found(&error) => None,
            Err(error) => return Err(error),
        };
        let _moving =
            MoveLease::begin(&self.namespace, vec![old.to_string(), destination.clone()])?;
        let bindings = self.lock_namespace().bindings(&old, directory)?;
        let _pin_charge = self
            .metadata
            .charge_with(|| (bindings.len() + 1) * (std::mem::size_of::<Arc<Inode>>() * 4 + 128))?;
        let mut pinned: Vec<_> = {
            let ns = self.lock_namespace();
            bindings
                .iter()
                .map(|(_, ino)| ns.nodes[ino].clone())
                .collect()
        };
        if let Some(target) = &target {
            pinned.push(target.clone());
        }
        pinned.sort_by_key(|node| node.ino);
        pinned.dedup_by_key(|node| node.ino);
        let mut gates = Vec::with_capacity(pinned.len());
        for node in &pinned {
            gates.push(node.flush.clone().lock_owned().await);
        }
        // Metadata can change externally without changing the content ETag, and
        // an implicit cached directory can acquire a marker. Discover the COPY
        // generation's actual metadata before committing a byte plan, not after
        // creating a destination. The disabled path retains its old I/O shape.
        let mut copy_heads = BTreeMap::new();
        let source_was_dirty = {
            let state = source.state.lock().unwrap();
            state.version > state.durable
        };
        if self.metadata.enabled() {
            for node in &pinned {
                let (key, has_remote, dirty, _key_charge) = {
                    let state = node.state.lock().unwrap();
                    if state.key != old && !state.key.starts_with(&format!("{old}/")) {
                        continue;
                    }
                    let backing = state.data_key.as_ref().unwrap_or(&state.key);
                    let charge = self.metadata.charge(backing.len() + 1)?;
                    let mut key = String::with_capacity(backing.len() + 1);
                    key.push_str(backing);
                    if file_type(state.mode) == FileType::Directory {
                        key.push('/');
                    }
                    (
                        key,
                        state.remote.is_some(),
                        state.version > state.durable,
                        charge,
                    )
                };
                if !has_remote && dirty {
                    continue;
                }
                let head = match self.store.head(&key).await {
                    Ok(head) => head,
                    Err(error) if !has_remote && not_found(&error) => continue,
                    Err(error) => return Err(error),
                };
                let charge = self.metadata.charge_with(|| {
                    crate::metadata_budget::head_bytes(&head)
                        + std::mem::size_of::<(u64, ObjectHead)>()
                        + crate::metadata_budget::LINKS
                })?;
                copy_heads.insert(
                    node.ino,
                    crate::metadata_budget::MetadataOwner::new(head, charge),
                );
            }
        }
        // Reserve the complete bounded COPY/publication working set before any
        // remote mutation. Credit transfers into canonical owners without a
        // release/reacquire race; unused credit is released on every exit.
        let mut move_credit = self.metadata.charge_with(|| {
            pinned
                .iter()
                .map(|node| {
                    let state = node.state.lock().unwrap();
                    let observed_head = copy_heads
                        .get(&node.ino)
                        .map(|head| crate::metadata_budget::head_bytes(head));
                    let mut head = 2 * observed_head.unwrap_or_else(|| {
                        state.remote.as_ref().map_or(0, |remote| remote.bytes())
                    }) + 1024;
                    if state.version > state.durable {
                        // A preceding flush can replace a small raw HEAD with
                        // percent-encoded local attributes. Include that known
                        // generation before allowing the flush or any COPY.
                        head = head.max(
                            state.metadata.encoding_bytes()
                                + 16 * write::metadata_growth(&self.config)
                                + std::mem::size_of::<ObjectHead>()
                                + 1024,
                        );
                    }
                    let new_len = destination.len() + state.key.len().saturating_sub(old.len());
                    4 * head
                        + 12 * new_len
                        + 2 * state.metadata_bytes()
                        + 4 * crate::metadata_budget::LINKS
                        + if state.writer.is_none() {
                            std::mem::size_of::<crate::inode::WriterState>()
                        } else {
                            0
                        }
                })
                .sum()
        })?;
        let tombstone_credit = self.lock_namespace().reserve_tombstone(&old)?;
        // Fund every cached participant's backing before COPY/DELETE or a dirty
        // flush can commit. Later backing-key publication must not admit late.
        for node in &pinned {
            node.state
                .lock()
                .unwrap()
                .writer_mut_from(&mut move_credit)?;
        }
        let mut published = false;
        let mut publish_move = |move_credit: &mut crate::metadata_budget::MetadataCharge| {
            if published {
                return Ok(());
            }
            let mut ns = self.lock_namespace();
            let mut state = source.state.lock().unwrap();
            if state.deleted || state.key != old {
                return Err(Error::Fs(libc::ENOENT));
            }
            if state
                .rename_target
                .as_ref()
                .is_some_and(|key| *key != destination)
            {
                return Err(Error::Fs(libc::EBUSY));
            }
            state.admit_metadata_from(move_credit, destination.len())?;
            // Retain the admitted backing across intent publication. Nothing
            // after begin_pending_move may reacquire it from the global budget.
            let writer = state.writer_mut_from(move_credit)?;
            if let Err(error) = ns.begin_pending_move(&old, &destination, source.ino) {
                state.settle_metadata();
                return Err(error);
            }
            writer.rename_target = Some(destination.clone());
            state.settle_metadata();
            published = true;
            Ok(())
        };
        // A failed dirty-flush admission has not started a rename. Publish its
        // persistent intent at the first mutating request instead; the scoped
        // MoveLease already excludes local writers during preparation. Existing
        // retry intent is never removed, and possibly applied requests retain it.
        self.flush_node_locked_before(&source, Some(&mut || publish_move(&mut move_credit)))
            .await?;
        // A dirty flush created a new generation. Keep its complete HTTP
        // properties only in this COPY operation's pre-admitted working set.
        if self.metadata.enabled()
            && source_was_dirty
            && source.state.lock().unwrap().remote.is_some()
        {
            let key = {
                let state = source.state.lock().unwrap();
                let key = state.data_key.as_ref().unwrap_or(&state.key);
                if directory {
                    format!("{key}/")
                } else {
                    key.to_string()
                }
            };
            let head = self.store.head(&key).await?;
            let charge = move_credit.take(crate::metadata_budget::head_bytes(&head))?;
            copy_heads.insert(
                source.ino,
                crate::metadata_budget::MetadataOwner::new(head, charge),
            );
        }
        // A clean/no-directory-object flush sends no request. Keep only the
        // scoped lease during read-only discovery; persistent intent starts at
        // COPY, after its fallible preparation, not before LIST or ETag HEAD.
        if directory {
            // Drain paged source objects incrementally; never materialize a subtree.
            let prefix = format!("{old}/");
            let _index_charge = move_credit.take(
                bindings.len()
                    * (std::mem::size_of::<(&str, Arc<Inode>)>() + crate::metadata_budget::LINKS),
            )?;
            let cached: BTreeMap<_, _> = {
                let ns = self.lock_namespace();
                bindings
                    .iter()
                    .map(|(key, ino)| (key.as_str(), ns.nodes[ino].clone()))
                    .collect()
            };
            let mut last_drained = None;
            loop {
                let page = self.store.list(&prefix, None, None).await?;
                if page.objects.is_empty() {
                    break;
                }
                for object in page.objects {
                    if last_drained
                        .as_ref()
                        .is_some_and(|key: &String| object.key <= *key)
                    {
                        return Err(self.again("rename_listing_repeated"));
                    }
                    let suffix = object
                        .key
                        .strip_prefix(&prefix)
                        .ok_or_else(|| Error::InvalidResponse("rename prefix escape".into()))?;
                    let target = format!("{destination}/{suffix}");
                    if self.metadata.enabled()
                        && cached.contains_key(object.key.trim_end_matches('/'))
                    {
                        let node = &cached[object.key.trim_end_matches('/')];
                        if !(copy_heads.contains_key(&node.ino)
                            || node.ino == source.ino && source_was_dirty)
                        {
                            return Err(Error::Fs(libc::ESTALE));
                        }
                    }
                    let etag = match object.etag {
                        Some(etag) => etag,
                        None => self.store.head(&object.key).await?.etag,
                    };
                    publish_move(&mut move_credit)?;
                    let copied = self.store.copy(&object.key, &target, &etag).await?;
                    if let Some(node) = cached.get(object.key.trim_end_matches('/')) {
                        let mut head = self.store.head(&target).await?;
                        if head.etag != copied {
                            return Err(Error::Fs(libc::ESTALE));
                        }
                        let mut state = node.state.lock().unwrap();
                        let mut _normalization = None;
                        if self.metadata.enabled() {
                            let expected = copy_heads.get(&node.ino).map(|head| &**head);
                            if expected.is_none_or(|expected| !same_copy_metadata(expected, &head))
                            {
                                return Err(Error::Fs(libc::ESTALE));
                            }
                            _normalization =
                                Some(move_credit.take(
                                    2 * crate::metadata_budget::head_bytes(expected.unwrap()),
                                )?);
                            compact_copy_head(&mut head);
                        }
                        state.admit_metadata_from(
                            &mut move_credit,
                            self.metadata.estimate(|| {
                                crate::metadata_budget::head_bytes(&head) + target.len()
                            }),
                        )?;
                        let remote = state.cache_remote_from(head, &mut move_credit)?;
                        if state.version == state.durable {
                            state.metadata = remote.metadata.clone();
                        }
                        state.remote = Some(remote);
                        state.writer_mut()?.data_key =
                            Some(crate::metadata_budget::SharedKey::from_admitted(
                                target.trim_end_matches('/').to_owned(),
                                &mut move_credit,
                            )?);
                        state.settle_metadata();
                    }
                    self.store.delete(&object.key).await?;
                    last_drained = Some(object.key);
                }
            }
        } else {
            let needs_copy =
                source.state.lock().unwrap().data_key.as_deref() != Some(destination.as_str());
            if needs_copy {
                let (remote, mut head, _copy_charge) = {
                    let state = source.state.lock().unwrap();
                    let remote = state.remote.clone().ok_or(Error::Fs(libc::EIO))?;
                    let head = copy_heads
                        .get(&source.ino)
                        .map(|head| (**head).clone())
                        .unwrap_or_else(|| remote.read_head());
                    let charge = move_credit.take(
                        self.metadata
                            .estimate(|| crate::metadata_budget::head_bytes(&head)),
                    )?;
                    (remote, head, charge)
                };
                publish_move(&mut move_credit)?;
                head.etag = self.store.copy(&old, &destination, &head.etag).await?;
                // Publish the backing key before DELETE can remove the old
                // source, including cancellation or a lost DELETE response.
                let mut state = source.state.lock().unwrap();
                state.admit_metadata_from(
                    &mut move_credit,
                    self.metadata
                        .estimate(|| crate::metadata_budget::head_bytes(&head) + destination.len()),
                )?;
                let remote = if self.metadata.enabled() {
                    state.cache_remote_from(head, &mut move_credit)?
                } else {
                    remote.with_generation(head.size, head.etag)?
                };
                if state.version == state.durable {
                    state.metadata = remote.metadata.clone();
                }
                state.remote = Some(remote);
                state.writer_mut()?.data_key =
                    Some(crate::metadata_budget::SharedKey::from_admitted(
                        destination.clone(),
                        &mut move_credit,
                    )?);
                state.settle_metadata();
            }
            let mut head = self.store.head(&destination).await?;
            if source
                .state
                .lock()
                .unwrap()
                .remote
                .as_ref()
                .is_none_or(|remote| remote.etag != head.etag)
            {
                return Err(Error::Fs(libc::ESTALE));
            }
            {
                let mut state = source.state.lock().unwrap();
                let mut _normalization = None;
                if self.metadata.enabled()
                    && copy_heads
                        .get(&source.ino)
                        .is_none_or(|expected| !same_copy_metadata(expected, &head))
                {
                    return Err(Error::Fs(libc::ESTALE));
                }
                if self.metadata.enabled() {
                    _normalization = Some(move_credit.take(
                        2 * crate::metadata_budget::head_bytes(
                            copy_heads.get(&source.ino).unwrap(),
                        ),
                    )?);
                    compact_copy_head(&mut head);
                }
                state.admit_metadata_from(
                    &mut move_credit,
                    self.metadata
                        .estimate(|| crate::metadata_budget::head_bytes(&head)),
                )?;
                let remote = state.cache_remote_from(head, &mut move_credit)?;
                if state.version == state.durable {
                    state.metadata = remote.metadata.clone();
                }
                state.remote = Some(remote);
                state.settle_metadata();
            }
            self.store.delete(&old).await?;
        }
        // Copy can change ETags, including for cached descendants. Refresh those
        // generations while their per-inode commit gates remain held.
        if directory {
            for node in &pinned {
                let info = {
                    let state = node.state.lock().unwrap();
                    (
                        state.key.clone(),
                        state.remote.is_some(),
                        file_type(state.mode) == FileType::Directory,
                    )
                };
                if info.0.starts_with(&format!("{old}/")) && info.1 {
                    let new = format!(
                        "{destination}{}{}",
                        &info.0[old.len()..],
                        if info.2 { "/" } else { "" }
                    );
                    let mut head = self.store.head(&new).await?;
                    let mut state = node.state.lock().unwrap();
                    let mut _normalization = None;
                    if self.metadata.enabled()
                        && copy_heads
                            .get(&node.ino)
                            .is_none_or(|expected| !same_copy_metadata(expected, &head))
                    {
                        return Err(Error::Fs(libc::ESTALE));
                    }
                    if self.metadata.enabled() {
                        _normalization = Some(move_credit.take(
                            2 * crate::metadata_budget::head_bytes(
                                copy_heads.get(&node.ino).unwrap(),
                            ),
                        )?);
                        compact_copy_head(&mut head);
                    }
                    state.admit_metadata_from(
                        &mut move_credit,
                        self.metadata
                            .estimate(|| crate::metadata_budget::head_bytes(&head)),
                    )?;
                    let remote = state.cache_remote_from(head, &mut move_credit)?;
                    if state.version == state.durable {
                        state.metadata = remote.metadata.clone();
                    }
                    state.remote = Some(remote);
                    state.settle_metadata();
                }
            }
        }
        // Reserve the complete publication before changing any name binding.
        // Failed admission leaves the retryable move markers and old live names.
        let _new_keys_charge = move_credit.take(self.metadata.estimate(|| {
            bindings.len() * std::mem::size_of::<crate::metadata_budget::SharedKey>()
        }))?;
        let mut ns = self.lock_namespace();
        let new_keys = bindings
            .iter()
            .map(|(key, ino)| {
                let new = format!("{destination}{}", &key[old.len()..]);
                if let Some(node) = ns.nodes.get(ino) {
                    let state = node.state.lock().unwrap();
                    if let Some(backing) = &state.data_key
                        && *backing == new
                    {
                        return Ok(backing.clone());
                    }
                }
                crate::metadata_budget::SharedKey::from_admitted(new, &mut move_credit)
            })
            .collect::<Result<Vec<_>>>()?;
        // Empty/pure-local directories reach this synchronous namespace commit
        // without remote mutation: the scoped lease suffices, so no persistent
        // retry intent is needed. There is no await during this publication.
        ns.tombstone_reserved(&old, tombstone_credit)?;
        ns.remove_tombstone(&destination);
        if let Some(ino) = ns.names.remove(destination.as_str())
            && let Some(target) = ns.nodes.get(&ino)
        {
            let mut state = target.state.lock().unwrap();
            state.deleted = true;
            if let Some(writer) = state.writer.as_deref_mut() {
                writer.extents.clear();
            }
            state.durable = state.version;
        }
        ns.forget_dirty(&destination);
        for ((key, &ino), new) in bindings.iter().map(|(key, ino)| (key, ino)).zip(new_keys) {
            ns.names.remove(key.as_str());
            ns.names.insert(new.clone(), ino);
            ns.forget_dirty(key);
            if let Ok(node) = ns.get(ino) {
                let mut state = node.state.lock().unwrap();
                state.key = new;
                if let Some(writer) = state.writer.as_deref_mut() {
                    writer.data_key = None;
                    if ino == source.ino {
                        writer.rename_target = None;
                    }
                }
                state.negative_lookups.clear();
                ns.track_dirty(ino, &state);
                state.settle_metadata();
            }
        }
        ns.changed(&destination);
        ns.remove_pending_move(&old);
        ns.remove_pending_move(&destination);
        ns.get(newparent)?
            .state
            .lock()
            .unwrap()
            .negative_lookups
            .remove(newname);
        Ok(())
    }

    pub fn setattr(
        &self,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        mtime: Option<SystemTime>,
    ) -> Result<FileAttr> {
        self.check_write()?;
        if ino == 1 {
            return Err(Error::Fs(libc::EOPNOTSUPP));
        }
        let node = self.node(ino)?;
        {
            let mut ns = self.lock_namespace();
            let mut state = node.state.lock().unwrap();
            if ns.is_moving(&state.key) || ns.is_deleting(&state.key) {
                return Err(self.again("setattr_binding_busy"));
            }
            if state.deleted {
                return Err(Error::Fs(libc::ENOENT));
            }
            let previous = (state.mode, state.uid, state.gid, state.mtime);
            if self.config.enable_perms {
                if let Some(mode) = mode {
                    state.mode = (state.mode & libc::S_IFMT) | (mode & 0o7777);
                }
                if let Some(uid) = uid {
                    state.uid = uid;
                }
                if let Some(gid) = gid {
                    state.gid = gid;
                }
            }
            if let Some(mtime) = mtime {
                state.mtime = mtime;
            }
            if let Err(error) = self.prepare_metadata(&mut state) {
                (state.mode, state.uid, state.gid, state.mtime) = previous;
                return Err(error);
            }
            state.version += 1;
            ns.track_dirty(node.ino, &state);
        }
        Ok(node.attr())
    }

    pub fn xattrs(&self, ino: u64) -> Result<crate::metadata_budget::Xattrs> {
        if self.config.disable_xattr {
            return Err(Error::Fs(libc::ENOSYS));
        }
        let node = self.node(ino)?;
        let state = node.state.lock().unwrap();
        let charge = self.metadata.charge_with(|| {
            2 * state.metadata.map_bytes()
                + state.metadata.len() * 5
                + state
                    .remote
                    .as_ref()
                    .map_or(0, |head| head.etag.len() + 128)
        })?;
        let mut attrs: BTreeMap<_, _> = state
            .metadata
            .iter()
            .map(|(k, v)| (format!("user.{k}"), v.to_vec()))
            .collect();
        if let Some(remote) = &state.remote {
            attrs.insert("s3.etag".into(), remote.etag.as_bytes().to_vec());
        }
        Ok(crate::metadata_budget::Xattrs::new(attrs, charge))
    }

    pub fn setxattr(&self, ino: u64, name: &str, value: Option<&[u8]>, flags: i32) -> Result<()> {
        self.check_write()?;
        if self.config.disable_xattr {
            return Err(Error::Fs(libc::ENOSYS));
        }
        let node = self.node(ino)?;
        if ino == 1 {
            return Err(Error::Fs(libc::EOPNOTSUPP));
        }
        let mut ns = self.lock_namespace();
        let mut state = node.state.lock().unwrap();
        if ns.is_moving(&state.key) || ns.is_deleting(&state.key) {
            return Err(self.again("setxattr_binding_busy"));
        }
        if state.deleted {
            return Err(Error::Fs(libc::ENOENT));
        }
        let Some(name) = name.strip_prefix("user.") else {
            return Ok(());
        };
        if name.eq_ignore_ascii_case(crate::backend::metadata::UPLOAD_RECEIPT) {
            return Err(Error::Fs(libc::EPERM));
        }
        if name == self.config.symlink_attr {
            return Ok(());
        }
        let exists = state.metadata.contains_key(name);
        if flags & libc::XATTR_CREATE != 0 && exists {
            return Err(Error::Fs(libc::EEXIST));
        }
        if !exists && (flags & libc::XATTR_REPLACE != 0 || value.is_none()) {
            return Err(Error::Fs(libc::ENODATA));
        }
        let size: usize = state
            .metadata
            .iter()
            .filter(|(k, _)| *k != name)
            .map(|(k, v)| k.len() + v.len())
            .sum();
        if size + name.len() + value.map_or(0, <[u8]>::len) > 65536 {
            return Err(Error::Fs(libc::E2BIG));
        }
        if let Some(value) = value {
            state.metadata.try_insert(name, value)?;
        } else {
            state.metadata.try_remove(name)?;
        }
        state.version += 1;
        state.settle_metadata();
        ns.track_dirty(node.ino, &state);
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.closing.store(true, Ordering::Release);
        let (cache, startup) = {
            let mut disk = self.disk.lock().unwrap();
            disk.closing = true;
            if let Some(deferred) = disk.deferred.take() {
                deferred.close();
            }
            (disk.cache.clone(), disk.startup.clone())
        };
        let deadline = self.config.request_timeout;
        // Teardown is independently owned before the first writer await. A
        // cancelled/failed flush cannot strand the optional directory lock.
        let close = (cache.is_some() || startup.is_some()).then(|| {
            tokio::spawn(async move {
                if let Some(cache) = cache {
                    cache.close(deadline).await?;
                }
                if let Some(startup) = startup {
                    tokio::time::timeout(Duration::from_secs(120) + deadline, startup)
                        .await
                        .map_err(|_| Error::Timeout("L2 startup shutdown"))?
                        .map_err(|error| Error::Config(error.to_string()))?;
                }
                Ok::<_, Error>(())
            })
        });
        let result = self.flush_all().await;
        if let Some(close) = close {
            match close.await {
                Ok(Ok(())) => (),
                Ok(Err(error)) => eprintln!("disk cache close failed: {error}"),
                Err(error) => eprintln!("disk cache close task failed: {error}"),
            }
        }
        // Cancelled multipart tasks retain their admission token through abort.
        // Do not tear down the runtime while that bounded cleanup is in flight.
        let _idle = self
            .flushers
            .acquire_many(self.config.max_flushers as u32)
            .await
            .map_err(|_| Error::Cancelled)?;
        result?;
        if !self.lock_namespace().pending_moves.is_empty() {
            return Err(Error::Backend {
                operation: "shutdown",
                code: "PendingRename".into(),
                message: "a failed rename must be retried before successful shutdown".into(),
            });
        }
        Ok(())
    }
    pub fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }
}
