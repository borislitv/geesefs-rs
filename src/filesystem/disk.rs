use super::*;

impl Filesystem {
    pub fn disk_cache_stats(&self) -> Option<crate::disk_cache::Stats> {
        self.disk
            .lock()
            .unwrap()
            .cache
            .as_ref()
            .map(|cache| cache.stats())
    }

    /// Validated L2 bytes delivered into the read pipeline, including read-ahead.
    pub fn disk_cache_read_bytes(&self) -> u64 {
        self.disk_read_bytes.load(Ordering::Relaxed)
    }

    /// Configured deduction from the data lane, including during recovery/bypass. Actual
    /// ownership is also visible in the shared data lane's used-byte counter.
    pub fn disk_cache_funding(&self) -> Option<crate::disk_cache::Funding> {
        if self.disk_funding_bytes == 0 {
            return None;
        }
        crate::disk_cache::Funding::derive(self.config.disk_cache_max_size?, self.data.limit()).ok()
    }

    pub fn disk_cache_state(&self) -> Option<crate::disk_cache::State> {
        let disk = self.disk.lock().unwrap();
        self.config.disk_cache_dir.as_ref()?;
        Some(disk.status.as_ref().map_or(
            if disk.bypass.is_some() {
                crate::disk_cache::State::Bypass
            } else {
                crate::disk_cache::State::Prepared
            },
            |status| status.state(),
        ))
    }

    pub fn disk_cache_bypass_reason(&self) -> Option<crate::backend::cache_scope::CacheBypass> {
        self.disk.lock().unwrap().bypass
    }

    /// Explicit startup step: prepare/lock the directory before backend startup,
    /// then attach only after the backend has established its persistent scope.
    /// Recovery is owned independently of caller cancellation; requests fall back
    /// while it runs, and a concurrent shutdown closes rather than installs it.
    pub async fn attach_disk_cache(
        self: &Arc<Self>,
        prepared: crate::disk_cache::PreparedDiskCache,
    ) -> Result<()> {
        let startup = {
            let mut disk = self.disk.lock().unwrap();
            if self.config.disk_cache_dir.is_none() || disk.attaching || self.is_closing() {
                return Err(Error::Config(
                    "invalid or repeated disk cache attachment".into(),
                ));
            }
            disk.attaching = true;
            if let Some(reason) = disk.bypass {
                eprintln!("disk cache bypass: {reason:?}");
                return Ok(());
            }
            let funding = prepared.funding(self.data.limit())?;
            if funding.required_bytes != self.disk_funding_bytes
                || Some(funding.capacity as u64) != self.config.disk_cache_max_size
            {
                return Err(Error::Config(
                    "disk cache preparation does not match configuration".into(),
                ));
            }
            disk.status = Some(prepared.status());
            let funded = prepared.fund(&self.data)?;
            if !funded.has_inventory() {
                disk.deferred = Some(funded);
                return Ok(());
            }
            self.start_disk_cache(&mut disk, funded)
        };
        startup
            .await
            .map_err(|error| Error::Config(error.to_string()))
    }

    fn start_disk_cache(
        &self,
        disk: &mut DiskTier,
        funded: crate::disk_cache::FundedPreparedDiskCache,
    ) -> DiskStartup {
        let owner = self.disk.clone();
        let deadline = self.config.request_timeout;
        let diagnostics = self.diagnostics.clone();
        // Spawn now, not when a waiter polls the shared completion. No victim,
        // loan or payload backing is retained by this single startup owner.
        let task = tokio::spawn(async move {
            let cache = crate::disk_cache::DiskCache::open_funded(funded)
                .await
                .map_err(|error| Arc::<str>::from(error.to_string()))?;
            cache.observe_spills(move |event| {
                diagnostics.warning("l2_spill_drop", || serde_json::json!({
                    "reason": event.reason.label(), "drops": event.total,
                    "active_spill_jobs": event.active_jobs, "copy_owned_bytes": event.copy_bytes,
                }));
            });
            let closing = {
                let mut disk = owner.lock().unwrap();
                if disk.closing {
                    true
                } else {
                    disk.cache = Some(cache.clone());
                    false
                }
            };
            if closing {
                cache
                    .close(deadline)
                    .await
                    .map_err(|error| Arc::<str>::from(error.to_string()))?;
            }
            Ok(())
        });
        let startup = async move {
            task.await
                .map_err(|error| Arc::<str>::from(error.to_string()))?
        }
        .boxed()
        .shared();
        disk.startup = Some(startup.clone());
        startup
    }

    // Called only after bounded population qualification. A later namespace or
    // generation change is checked again before any record is submitted.
    fn start_disk_for_fill(&self) {
        let mut disk = self.disk.lock().unwrap();
        if !disk.closing
            && let Some(funded) = disk.deferred.take()
        {
            drop(self.start_disk_cache(&mut disk, funded));
        }
    }

    /// Publish admitted records. Call after completing the read/fill future:
    /// an early source reply does not promise completed population or durability.
    pub async fn drain_disk_cache(&self, deadline: Duration) -> Result<()> {
        let startup = self.disk.lock().unwrap().startup.clone();
        tokio::time::timeout(deadline, async {
            if let Some(startup) = startup {
                startup
                    .await
                    .map_err(|error| Error::Config(error.to_string()))?;
            }
            let cache = self.disk.lock().unwrap().cache.clone();
            if let Some(cache) = cache {
                cache.drain(deadline).await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Timeout("L2 drain"))?
    }

    pub fn disk_read_decisions(&self) -> [u64; 16] {
        std::array::from_fn(|index| self.disk_decisions[index].load(Ordering::Relaxed))
    }

    pub(super) fn record_disk_decision(&self, reason: read::DiskDecision) {
        self.disk_decisions[reason as usize].fetch_add(1, Ordering::Relaxed);
        if let Some(trace) = metrics::context() {
            trace.debug(
                "l2_read_eligibility",
                || serde_json::json!({"reason": reason.label()}),
            );
        }
    }

    pub(super) async fn disk_read_window(
        &self,
        node: Arc<Inode>,
        generation: u64,
        snapshot: Arc<write::Snapshot>,
        charge: &mut crate::budget::Reservation,
        deadline: tokio::time::Instant,
    ) -> Option<read::DiskRead> {
        if self.is_closing() {
            self.record_disk_decision(read::DiskDecision::Closing);
            return None;
        }
        let (cache, namespace) = {
            let disk = self.disk.lock().unwrap();
            let Some(cache) = disk.cache.clone() else {
                self.record_disk_decision(read::DiskDecision::Unavailable);
                return None;
            };
            let Some(namespace) = disk.namespace else {
                self.record_disk_decision(read::DiskDecision::NamespaceIdentity);
                return None;
            };
            (cache, namespace)
        };
        // Borrow one existing per-block bookkeeping credit for qualification.
        // Only four funded read-work owners can enter the blocking executor;
        // the remaining windows wait key-free on the existing FIFO semaphore.
        let slot = match cache
            .read_admission(
                charge.split(crate::disk_cache::READ_WAIT_BYTES),
                deadline.saturating_duration_since(tokio::time::Instant::now()),
            )
            .await
        {
            Ok(slot) => slot,
            Err(reason) => {
                self.record_disk_decision(read::DiskDecision::Admission);
                read::debug_disk_fallback(&cache, reason);
                return None;
            }
        };
        let ns = self.namespace.clone();
        let counts = self.disk_decisions.clone();
        let trace = metrics::context();
        let qualified = slot
            .qualify(move || {
                let record = |reason: read::DiskDecision| {
                    counts[reason as usize].fetch_add(1, Ordering::Relaxed);
                    if let Some(trace) = &trace {
                        trace.debug(
                            "l2_read_eligibility",
                            || serde_json::json!({"reason": reason.label()}),
                        );
                    }
                };
                // No namespace guard is held while waiting for an inode, and no
                // guard escapes into disk/source I/O. The canonical snapshot remains
                // charged to its original metadata owner; no identity Vec is made.
                let check_namespace = || {
                    let ns = match ns.try_lock() {
                        Ok(ns) => ns,
                        Err(std::sync::TryLockError::WouldBlock) => {
                            record(read::DiskDecision::NamespaceContended);
                            ns.lock().map_err(|_| read::DiskDecision::LockPoisoned)?
                        }
                        Err(_) => return Err(read::DiskDecision::LockPoisoned),
                    };
                    Self::check_disk_namespace(&ns, &snapshot.key)
                };
                check_namespace()?;
                let state = match node.state.try_lock() {
                    Ok(state) => state,
                    Err(std::sync::TryLockError::WouldBlock) => {
                        record(read::DiskDecision::InodeContended);
                        node.state
                            .lock()
                            .map_err(|_| read::DiskDecision::LockPoisoned)?
                    }
                    Err(_) => return Err(read::DiskDecision::LockPoisoned),
                };
                Self::check_disk_state(&state, generation)?;
                if state.key != snapshot.key || state.size != snapshot.size {
                    return Err(read::DiskDecision::Generation);
                }
                drop(state);
                // A parent MoveLease can begin while the child inode is held.
                // Revalidate names after that wait, without nesting the locks.
                check_namespace()
            })
            .await;
        match qualified {
            Ok((slot, decision)) => {
                charge.merge(slot.release_credit());
                self.record_disk_decision(match decision {
                    Ok(()) => read::DiskDecision::Eligible,
                    Err(reason) => reason,
                });
                decision.ok().map(|()| read::DiskRead { cache, namespace })
            }
            Err(reason) => {
                // Actual blocked work retains its credit. Source output was
                // independently admitted and does not reclaim that live owner.
                self.record_disk_decision(read::DiskDecision::Admission);
                read::debug_disk_fallback(&cache, reason);
                None
            }
        }
    }

    async fn qualify_disk_population<T>(
        &self,
        node: &Inode,
        generation: u64,
        path: &str,
        deadline: tokio::time::Instant,
        qualified: impl Fn(&State) -> T,
    ) -> Option<T> {
        let mut waited = false;
        loop {
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            match self.check_disk_population(node, generation, path, &qualified) {
                Ok(value) => return Some(value),
                Err(
                    reason @ (read::DiskDecision::NamespaceContended
                    | read::DiskDecision::InodeContended),
                ) => {
                    if !waited {
                        self.record_disk_decision(reason);
                        waited = true;
                    }
                }
                Err(_) => return None,
            }
            // Unlike required-read qualification, this also runs before cache
            // startup, without a ReadAdmission. Retry in the existing funded fill
            // instead of spawning another owner/blocking worker. No guard crosses
            // this wait; cancellation drops it, and one cumulative population
            // deadline bounds all retries, startup and spill admission.
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_millis(1)),
            )
            .await;
        }
    }

    pub(super) fn check_disk_population<T>(
        &self,
        node: &Inode,
        generation: u64,
        path: &str,
        qualified: &impl Fn(&State) -> T,
    ) -> std::result::Result<T, read::DiskDecision> {
        if self.is_closing() {
            return Err(read::DiskDecision::Closing);
        }
        // Both acquisitions are nonblocking, even when nested. Qualification and
        // key construction observe namespace and inode state together.
        let reason = |error| match error {
            std::sync::TryLockError::WouldBlock => read::DiskDecision::NamespaceContended,
            std::sync::TryLockError::Poisoned(_) => read::DiskDecision::LockPoisoned,
        };
        let ns = self.namespace.try_lock().map_err(reason)?;
        let state = node.state.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => read::DiskDecision::InodeContended,
            std::sync::TryLockError::Poisoned(_) => read::DiskDecision::LockPoisoned,
        })?;
        Self::check_disk_state(&state, generation)?;
        if state.key.as_str() != path {
            return Err(read::DiskDecision::Generation);
        }
        Self::check_disk_namespace(&ns, path)?;
        Ok(qualified(&state))
    }

    fn check_disk_state(
        state: &State,
        generation: u64,
    ) -> std::result::Result<(), read::DiskDecision> {
        if state.deleted {
            return Err(read::DiskDecision::Deleted);
        }
        if state.version != state.durable
            || !state.extents.is_empty()
            || state.visible_remote_size < state.size
        {
            return Err(read::DiskDecision::Dirty);
        }
        if state.pending_upload.is_some()
            || state.rename_target.is_some()
            || state.data_key.is_some()
        {
            return Err(read::DiskDecision::Pending);
        }
        if file_type(state.mode) != FileType::RegularFile {
            return Err(read::DiskDecision::NotRegular);
        }
        if state
            .remote
            .as_ref()
            .is_none_or(|head| head.size != state.size || head.etag.is_empty())
        {
            return Err(read::DiskDecision::RemoteIdentity);
        }
        if read::generation(state.version, state.remote.as_ref()) != generation {
            return Err(read::DiskDecision::Generation);
        }
        Ok(())
    }

    fn check_disk_namespace(
        ns: &Namespace,
        key: &str,
    ) -> std::result::Result<(), read::DiskDecision> {
        if key
            .match_indices('/')
            .map(|(end, _)| end)
            .chain(std::iter::once(key.len()))
            .any(|end| {
                let prefix = &key[..end];
                ns.moving.contains(prefix)
                    || ns.pending_moves.contains_key(prefix)
                    || ns.pending_deletes.contains_key(prefix)
                    || ns.is_hidden(prefix)
            })
        {
            return Err(read::DiskDecision::Pending);
        }
        Ok(())
    }

    pub(super) async fn populate_disk(
        &self,
        node: &Inode,
        generation: u64,
        path: &str,
        offset: u64,
        block: &Block,
        deadline: tokio::time::Instant,
    ) {
        if block.is_disk_origin()
            || self.disk_cache_state() == Some(crate::disk_cache::State::Recovering)
        {
            return;
        }
        if self
            .qualify_disk_population(node, generation, path, deadline, |_| ())
            .await
            .is_none()
        {
            return;
        }
        self.start_disk_for_fill();
        let startup = self.disk.lock().unwrap().startup.clone();
        if let Some(startup) = startup
            && !matches!(tokio::time::timeout_at(deadline, startup).await, Ok(Ok(())))
        {
            return;
        }
        let disk = {
            let disk = self.disk.lock().unwrap();
            let (Some(cache), Some(namespace)) = (disk.cache.clone(), disk.namespace) else {
                return;
            };
            read::DiskRead { cache, namespace }
        };
        let mut relative = 0;
        while relative < block.as_slice().len() {
            let at = offset + relative as u64;
            // Best-effort population uses the adapter's bounded copy/job admission.
            // Revalidate namespace AND identity after every wait.
            let slot = match disk.cache.spill_admission(deadline).await {
                Ok(slot) => slot,
                Err(reason) => {
                    disk.cache.dropped_spill(reason);
                    return;
                }
            };
            let key = self
                .qualify_disk_population(node, generation, path, deadline, |state| {
                    let head = state.remote.as_ref().expect("qualified clean identity");
                    let amount = (read::block_end(at, state.size).saturating_sub(at) as usize)
                        .min(block.as_slice().len() - relative);
                    crate::disk_cache::DiskKey::new(
                        &disk.namespace,
                        state.key.as_bytes(),
                        head.etag.as_bytes(),
                        state.size,
                        at,
                        amount,
                    )
                    .ok()
                })
                .await;
            let Some(Some(key)) = key else {
                return;
            };
            let end = relative + key.covered_len();
            // No cache/inode/namespace lock and no await while copying. Adapter
            // owns only its admitted visible copy, never this full source backing.
            let part = block.slice(relative..end);
            slot.demote(key, part);
            relative = end;
        }
    }
}
