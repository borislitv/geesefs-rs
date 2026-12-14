use super::*;
use tokio::sync::watch;

type FlightKey = (u64, u64, Arc<str>);
type FlightSender = watch::Sender<Option<ColdResult>>;

#[derive(Clone, Copy)]
enum ColdResult {
    Missing,
    Found(u64, Instant),
}

/// Entries exist only for the lifetime of a cold request. No retained results.
#[derive(Default)]
pub(super) struct Flights(Mutex<BTreeMap<FlightKey, FlightSender>>);

struct Owner<'a> {
    flights: &'a Flights,
    key: FlightKey,
    outcome: Option<ColdResult>,
    _charge: crate::metadata_budget::MetadataCharge,
}

impl Flights {
    fn enter(
        &self,
        parent: u64,
        epoch: u64,
        name: &str,
        metadata: &crate::metadata_budget::MetadataBudget,
    ) -> std::result::Result<Option<Owner<'_>>, watch::Receiver<Option<ColdResult>>> {
        let key = (parent, epoch, Arc::from(name));
        let mut flights = self.0.lock().unwrap();
        if let Some(active) = flights.get(&key) {
            return Err(active.subscribe());
        }
        let Ok(charge) = metadata.charge_with(|| {
            name.len() + size_of::<(FlightKey, FlightSender)>() + crate::metadata_budget::LINKS
        }) else {
            // Sharing is optional. Do not retain an unfunded entry or lose a
            // definitive ENOENT when only the registry would exceed the limit.
            return Ok(None);
        };
        flights.insert(key.clone(), watch::channel(None).0);
        Ok(Some(Owner {
            flights: self,
            key,
            outcome: None,
            _charge: charge,
        }))
    }
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        let sender = self.flights.0.lock().unwrap().remove(&self.key);
        if let Some(sender) = sender
            && self.outcome.is_some()
        {
            let _ = sender.send(self.outcome);
        }
    }
}

struct LookupObservation<'a> {
    parent: u64,
    name: &'a str,
    key: &'a str,
    epoch: u64,
    started: Instant,
    binding: Option<(u64, u64, Option<String>)>,
}

impl<'a> LookupObservation<'a> {
    fn new(ns: &Namespace, parent: u64, name: &'a str, key: &'a str) -> Self {
        let binding = ns.named(key).map(|node| {
            let state = node.state.lock().unwrap();
            (
                node.ino,
                state.version,
                state.remote.as_ref().map(|h| h.etag.clone()),
            )
        });
        Self {
            parent,
            name,
            key,
            epoch: ns.epoch,
            started: Instant::now(),
            binding,
        }
    }

    fn can_publish(&self, ns: &Namespace, state: &State) -> bool {
        state.can_replace_metadata(self.started)
            && !(file_type(state.mode) == FileType::Directory && ns.has_dirty_descendants(self.key))
    }
}

impl Filesystem {
    fn check_lookup_parent(
        &self,
        ns: &Namespace,
        parent: u64,
        name: &str,
        key: &str,
    ) -> Result<()> {
        let node = ns.get(parent)?;
        let state = node.state.lock().unwrap();
        if state.deleted
            || file_type(state.mode) != FileType::Directory
            || child(&state.key, name)? != key
        {
            return Err(self.again("lookup_parent_changed"));
        }
        Ok(())
    }

    /// Validate the same observation before publishing either a HEAD or a miss.
    /// A positive response can survive an unrelated namespace mutation.
    fn publication_target(
        &self,
        ns: &mut Namespace,
        observation: &LookupObservation<'_>,
    ) -> Result<Option<Arc<Inode>>> {
        let key = observation.key;
        self.check_lookup_parent(ns, observation.parent, observation.name, key)?;
        if ns.is_moving(key) || ns.is_deleting(key) || ns.hidden(key) {
            return Err(self.again("lookup_binding_busy"));
        }
        let node = ns.named(key);
        match (&node, &observation.binding) {
            (None, None) => {}
            (Some(node), Some((ino, version, etag))) => {
                let state = node.state.lock().unwrap();
                if node.ino != *ino
                    || state.version != *version
                    || state.remote.as_ref().map(|h| &h.etag) != etag.as_ref()
                {
                    return Err(self.again("lookup_generation_changed"));
                }
            }
            _ => return Err(self.again("lookup_binding_changed")),
        }
        Ok(node)
    }
    pub async fn lookup(&self, parent: u64, name: &str) -> Result<Arc<Inode>> {
        self.lookup_inner(parent, name, true).await
    }

    pub(super) async fn lookup_inner(
        &self,
        parent: u64,
        name: &str,
        coalesce: bool,
    ) -> Result<Arc<Inode>> {
        let key = self.child_key(parent, name)?;
        if self.config.effective_list_type() == crate::config::ListType::Extended
            && !self.config.stat_cache_ttl.is_zero()
        {
            let preload = {
                let mut ns = self.lock_namespace();
                let negative = ns
                    .get(parent)?
                    .state
                    .lock()
                    .unwrap()
                    .negative_lookups
                    .get(name)
                    .is_some_and(|fetched| fetched.elapsed() < self.config.stat_cache_ttl);
                let preload = !ns.is_moving(&key)
                    && !ns.is_deleting(&key)
                    && !ns.hidden(&key)
                    && ns.named(&key).is_none()
                    && !negative;
                if preload && self.cached_directory_absence(&ns, parent, &key) {
                    return Err(Error::Fs(libc::ENOENT));
                }
                preload
            };
            if preload {
                // Speculation is optional. An absent/failed/standard-metadata
                // page never replaces the normal authoritative lookup below.
                let _ = tokio::time::timeout(
                    self.config.http_timeout,
                    self.preload_directory(parent, coalesce),
                )
                .await;
            }
        }
        let mut completed = None;
        let (observation, mut owner) = loop {
            let (epoch, mut wait) = {
                let mut ns = self.lock_namespace();
                self.check_lookup_parent(&ns, parent, name, &key)?;
                if ns.is_moving(&key) {
                    return Err(self.again("lookup_moving"));
                }
                if ns.is_deleting(&key) {
                    return Err(self.again("lookup_deleting"));
                }
                if ns.hidden(&key) {
                    return Err(Error::Fs(libc::ENOENT));
                }
                if let Some(node) = ns.named(&key) {
                    let state = node.state.lock().unwrap();
                    if matches!(completed, Some((epoch, ColdResult::Found(ino, fetched)))
                        if epoch == ns.epoch && node.ino == ino && state.fetched == fetched)
                        || state.rename_target.is_some()
                        || state.data_key.is_some()
                        || state.version > state.durable
                        || state.metadata_known
                            && state.fetched.elapsed() < self.config.stat_cache_ttl
                        || file_type(state.mode) == FileType::Directory
                            && ns.has_dirty_descendants(&key)
                    {
                        drop(state);
                        return Ok(node);
                    }
                } else if matches!(completed, Some((epoch, ColdResult::Missing)) if epoch == ns.epoch)
                {
                    return Err(Error::Fs(libc::ENOENT));
                }
                if self.config.negative_lookup_cache_size > 0 {
                    let parent = ns.get(parent)?;
                    let mut state = parent.state.lock().unwrap();
                    if state
                        .negative_lookups
                        .get(name)
                        .is_some_and(|when| when.elapsed() < self.config.stat_cache_ttl)
                    {
                        return Err(Error::Fs(libc::ENOENT));
                    }
                    state.negative_lookups.remove(name);
                }
                if self.cached_directory_absence(&ns, parent, &key) {
                    return Err(Error::Fs(libc::ENOENT));
                }
                let observation = LookupObservation::new(&ns, parent, name, &key);
                // Mutations need their own observation, even if a reader is stalled.
                if !coalesce || observation.binding.is_some() {
                    break (observation, None);
                }
                match self
                    .cold_lookups
                    .enter(parent, ns.epoch, name, &self.metadata)
                {
                    Ok(owner) => break (observation, owner),
                    Err(waiter) => (ns.epoch, waiter),
                }
            };
            // Only already subscribed callers see the result. Revalidate the
            // epoch and binding; cancellation/errors publish no observation.
            let _ = wait.changed().await;
            completed = wait.borrow().map(|result| (epoch, result));
        };
        let started = observation.started;
        let (directory, head) = match self.store.head(&key).await {
            Ok(head) => (false, Some(head)),
            Err(error) if not_found(&error) => {
                let marker = if self.config.no_dir_object {
                    None
                } else {
                    match self.store.head(&format!("{key}/")).await {
                        Ok(head) => Some(head),
                        Err(error) if not_found(&error) => None,
                        Err(error) => return Err(error),
                    }
                };
                if let Some(head) = marker {
                    (true, Some(head))
                } else {
                    if self.config.no_implicit_dir {
                        return Err(self.missing(&observation, owner.as_mut())?);
                    }
                    let page = self.store.list(&format!("{key}/"), Some("/"), None).await?;
                    if page.objects.is_empty() && page.common_prefixes.is_empty() {
                        return Err(self.missing(&observation, owner.as_mut())?);
                    }
                    (true, None)
                }
            }
            Err(error) => return Err(error),
        };
        let charge = self
            .admit_metadata(
                if self.metadata.enabled() {
                    Inode::metadata_estimate(&key, head.as_ref())
                } else {
                    0
                },
                observation.binding.is_none(),
            )
            .await?;
        let mut ns = self.lock_namespace();
        if let Some(node) = self.publication_target(&mut ns, &observation)? {
            let mut fresh =
                Inode::new_admitted(node.ino, key.clone(), directory, head, &self.config, charge)?
                    .state
                    .into_inner()
                    .unwrap();
            fresh.fetched = started;
            let mut state = node.state.lock().unwrap();
            if observation.can_publish(&ns, &state) {
                state.replace_metadata(fresh)?;
            }
            drop(state);
            return Ok(node);
        }
        let node = ns.try_install(&key, |ino| {
            let node =
                Inode::new_admitted(ino, key.clone(), directory, head, &self.config, charge)?;
            node.state.lock().unwrap().fetched = started;
            Ok(node)
        })?;
        if let Some(owner) = owner.as_mut() {
            owner.outcome = Some(ColdResult::Found(node.ino, started));
        }
        Ok(node)
    }

    fn cached_directory_absence(&self, ns: &Namespace, parent: u64, key: &str) -> bool {
        if self.config.negative_lookup_cache_size == 0 || ns.named(key).is_some() {
            return false;
        }
        let Ok(parent) = ns.get(parent) else {
            return false;
        };
        let state = parent.state.lock().unwrap();
        if state.deleted
            || ns.names.get(&state.key) != Some(&parent.ino)
            || ns.is_moving(&state.key)
            || ns.is_deleting(&state.key)
        {
            return false;
        }
        let prefix = if state.key.is_empty() {
            String::new()
        } else {
            format!("{}/", state.key)
        };
        if !key.strip_prefix(&prefix).is_some_and(direct_directory_name) {
            return false;
        }
        // Only proven-complete directories enter this existing, charged cache.
        // The shared flat page may contain names outside the emitted READDIR
        // chunk, including marker objects or descendants of implicit directories.
        self.subtree_pages
            .get(&(ns.epoch, prefix))
            .is_some_and(|page| {
                page.fetched.elapsed() < self.config.stat_cache_ttl
                    && !page.objects.iter().any(|(listed, _)| {
                        listed.as_str() == key
                            || listed
                                .strip_prefix(key)
                                .is_some_and(|rest| rest.starts_with('/'))
                    })
            })
    }

    async fn preload_directory(&self, parent: u64, wait: bool) -> Result<()> {
        let node = self.node(parent)?;
        let _gate = if wait {
            node.preload.lock().await
        } else if let Ok(gate) = node.preload.try_lock() {
            gate
        } else {
            return Ok(());
        };
        let Some((prefix, epoch)) = self.preload_snapshot(&node)? else {
            return Ok(());
        };
        let fetched = std::time::Instant::now();
        let page = self.store.list(&prefix, Some("/"), None).await;
        {
            let mut ns = self.lock_namespace();
            if ns.epoch != epoch {
                return Err(self.again("preload_epoch_changed"));
            }
            // This records an attempt, not an authoritative negative listing.
            if let Ok(charge) = self
                .metadata
                .charge(std::mem::size_of::<(u64, Instant)>() + crate::metadata_budget::LINKS)
            {
                self.preloaded_directories
                    .insert(parent, Arc::new((fetched, charge)));
            }
            ns.hidden("");
        }
        for object in page?
            .objects
            .into_iter()
            .take(crate::backend::extended_list::MAX_PAGE_ENTRIES)
        {
            self.preload_object(object, &prefix, epoch, fetched).await?;
        }
        Ok(())
    }

    fn preload_snapshot(&self, node: &Inode) -> Result<Option<(String, u64)>> {
        let ns = self.lock_namespace();
        if self
            .preloaded_directories
            .get(&node.ino)
            .is_some_and(|fetched| fetched.0.elapsed() < self.config.stat_cache_ttl)
        {
            return Ok(None);
        }
        let state = node.state.lock().unwrap();
        if state.deleted || ns.is_moving(&state.key) || ns.is_deleting(&state.key) {
            return Err(self.again("preload_binding_busy"));
        }
        let prefix = if state.key.is_empty() {
            String::new()
        } else {
            format!("{}/", state.key)
        };
        Ok(Some((prefix, ns.epoch)))
    }

    fn preload_missing(&self, ns: &Namespace, key: &str, epoch: u64) -> Result<bool> {
        if ns.epoch != epoch {
            return Err(self.again("preload_epoch_changed"));
        }
        Ok(!ns.is_hidden(key)
            && !ns.is_moving(key)
            && !ns.is_deleting(key)
            && ns.named(key).is_none())
    }

    async fn preload_object(
        &self,
        object: crate::backend::extended_list::ListedObject,
        prefix: &str,
        epoch: u64,
        fetched: Instant,
    ) -> Result<()> {
        if !Self::preload_regular_object(&object, prefix)? {
            return Ok(());
        }
        if !self.preload_missing(&self.lock_namespace(), &object.key, epoch)? {
            return Ok(());
        }
        let (key, entry) = listed_object(object, fetched, &self.metadata)?;
        // Speculation uses the same yielding admission as authoritative lookups;
        // never retain the namespace mutex across this cancellable scan.
        let charge = self
            .admit_metadata(
                if self.metadata.enabled() {
                    Inode::metadata_estimate(&key, None)
                } else {
                    0
                },
                true,
            )
            .await?;
        self.install_preloaded(key, entry, fetched, epoch, charge)
    }

    fn install_preloaded(
        &self,
        key: crate::metadata_budget::SharedKey,
        entry: DirectoryMetadata,
        fetched: Instant,
        epoch: u64,
        charge: crate::metadata_budget::MetadataCharge,
    ) -> Result<()> {
        let mut ns = self.lock_namespace();
        if !self.preload_missing(&ns, &key, epoch)? {
            return Ok(());
        }
        ns.try_install(&key, |ino| {
            let node = Inode::cached_admitted(
                ino,
                key.clone(),
                false,
                entry.head,
                entry.last_modified,
                &self.config,
                charge,
            )?;
            node.state.lock().unwrap().fetched = fetched;
            Ok(node)
        })?;
        Ok(())
    }

    fn preload_regular_object(
        object: &crate::backend::extended_list::ListedObject,
        prefix: &str,
    ) -> Result<bool> {
        let Some(name) = object.key.strip_prefix(prefix) else {
            return Err(Error::InvalidResponse("preload prefix escape".into()));
        };
        if name.is_empty() || name.contains('/') {
            return Ok(false);
        }
        child(prefix.trim_end_matches('/'), name)?;
        Ok(object.metadata.is_some() && object.etag.as_ref().is_some_and(|etag| !etag.is_empty()))
    }

    fn missing(
        &self,
        observation: &LookupObservation<'_>,
        owner: Option<&mut Owner<'_>>,
    ) -> Result<Error> {
        let LookupObservation {
            parent,
            name,
            key,
            epoch,
            started,
            ..
        } = *observation;
        let mut ns = self.lock_namespace();
        if ns.epoch != epoch {
            return Ok(self.again("missing_epoch_changed"));
        }
        if let Some(node) = self.publication_target(&mut ns, observation)? {
            let mut state = node.state.lock().unwrap();
            if !observation.can_publish(&ns, &state) {
                return Ok(self.again("missing_generation_changed"));
            }
            state.deleted = true;
            drop(state);
            ns.names.remove(key);
            ns.changed(key);
        }
        if self.config.negative_lookup_cache_size > 0
            && started.elapsed() < self.config.stat_cache_ttl
        {
            let node = ns.get(parent)?;
            let mut state = node.state.lock().unwrap();
            state
                .negative_lookups
                .retain(|_, when| when.elapsed() < self.config.stat_cache_ttl);
            if state.negative_lookups.len() >= self.config.negative_lookup_cache_size
                && !state.negative_lookups.contains_key(name)
                && let Some(oldest) = state
                    .negative_lookups
                    .iter()
                    .min_by_key(|(_, when)| *when)
                    .map(|(name, _)| name.clone())
            {
                state.negative_lookups.remove(&oldest);
            }
            state.settle_metadata();
            let growth = name.len()
                + std::mem::size_of::<(String, std::time::Instant)>()
                + crate::metadata_budget::LINKS;
            // Negative caching is optional: lack of cache space must not turn
            // an authoritative ENOENT into an admission failure.
            if state.admit_metadata(growth).is_ok() {
                state.negative_lookups.insert(name.into(), started);
                state.settle_metadata();
            }
        }
        if let Some(owner) = owner {
            owner.outcome = Some(ColdResult::Missing);
        }
        Ok(Error::Fs(libc::ENOENT))
    }
}
