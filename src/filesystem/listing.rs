use super::*;

/// A proper prefix sorts before the boundary as a dirent, but the trailing
/// slash can still put it beyond the raw wire high-water key.
fn ambiguous_prefixes<'a>(
    boundary: &'a str,
    after: &'a str,
    high: &'a str,
) -> impl Iterator<Item = &'a str> {
    boundary.char_indices().skip(1).filter_map(move |(i, ch)| {
        let name = &boundary[..i];
        (ch < '/'
            && name > after
            && crate::namespace::valid_component(name)
            && name.bytes().chain(*b"/").gt(high.bytes()))
        .then_some(name)
    })
}

impl Filesystem {
    pub async fn directory_chunk(
        &self,
        ino: u64,
        after: &str,
        limit: usize,
    ) -> Result<Vec<DirEntry>> {
        Ok(self
            .directory_remainder(ino, after, after, limit)
            .await?
            .entries)
    }

    pub async fn directory_remainder(
        &self,
        ino: u64,
        page_after: &str,
        after: &str,
        limit: usize,
    ) -> Result<DirectoryRemainder> {
        self.directory_chunk_inner(ino, page_after, limit, after)
            .await
    }

    fn listed_node(
        &self,
        ns: &mut Namespace,
        key: &str,
        entry: &mut DirectoryMetadata,
        mut charge: crate::metadata_budget::MetadataCharge,
    ) -> Result<Arc<Inode>> {
        let make = |ino| {
            let key = match entry.key.take().filter(|owner| owner.as_str() == key) {
                Some(owner) => owner,
                None => {
                    crate::metadata_budget::SharedKey::from_admitted(key.to_owned(), &mut charge)?
                }
            };
            let node = Inode::cached_admitted(
                ino,
                key,
                entry.directory,
                entry.head.take(),
                entry.last_modified,
                &self.config,
                charge,
            )?;
            {
                let mut state = node.state.lock().unwrap();
                state.metadata_known = entry.known;
                state.fetched = entry.fetched;
            }
            Ok(node)
        };
        if let Some(node) = ns.named(key) {
            let dirty_descendants = entry.directory && ns.has_dirty_descendants(key);
            let mut state = node.state.lock().unwrap();
            if !ns.is_moving(key)
                && !ns.is_deleting(key)
                && !dirty_descendants
                && state.can_replace_metadata(entry.fetched)
            {
                if entry.known {
                    state.replace_metadata(make(node.ino)?.state.into_inner().unwrap())?;
                } else if entry.directory
                    && self.config.no_dir_object
                    && state.remote.is_none()
                    && file_type(state.mode) == FileType::Directory
                {
                    // A common prefix validates an implicit directory's presence,
                    // not authoritative user metadata for a marker object.
                    state.fetched = entry.fetched;
                }
            }
            drop(state);
            return Ok(node);
        }
        ns.try_install(key, make)
    }

    /// An existence check needs neither ordering nor a published child inode.
    /// Only rmdir already holds the prefix lease when it reaches this point.
    pub(super) async fn directory_empty(&self, ino: u64, leased: bool) -> Result<bool> {
        let snapshot =
            self.directory_snapshot(&self.lock_namespace(), ino, !leased, Instant::now())?;
        let prefix = &snapshot.prefix;
        if !self
            .local_directory_entries(prefix, "", 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
        let mut token = None;
        loop {
            let page = self
                .store
                .list_page(
                    ListReason::DirectoryEmpty,
                    prefix,
                    Some("/"),
                    token.as_deref(),
                    None,
                )
                .await?;
            let keys = page
                .objects
                .iter()
                .map(|o| &o.key)
                .chain(&page.common_prefixes);
            for key in keys {
                let relative = key
                    .strip_prefix(prefix)
                    .ok_or_else(|| Error::InvalidResponse("directory prefix escape".into()))?;
                if !relative.is_empty() && !self.lock_namespace().hidden(key.trim_end_matches('/'))
                {
                    return Ok(false);
                }
            }
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
        let ns = self.lock_namespace();
        if snapshot.node.directory_epoch.load(Ordering::Relaxed) != snapshot.epoch
            || ns.names.get(prefix.trim_end_matches('/')) != Some(&ino)
        {
            return Err(self.again("directory_generation_changed"));
        }
        Ok(true)
    }

    async fn directory_chunk_inner(
        &self,
        ino: u64,
        after: &str,
        limit: usize,
        resume_after: &str,
    ) -> Result<DirectoryRemainder> {
        // Reclaim expired cache owners before admitting any listing metadata,
        // including on a miss for a different directory/page key.
        self.directory_pages.run_pending_tasks();
        let cacheable = !self.config.stat_cache_ttl.is_zero() && limit > 0;
        let mut waited = false;
        let (mut snapshot, owner) = loop {
            let mut wait = {
                let ns = self.lock_namespace();
                let snapshot = self.directory_snapshot(&ns, ino, true, Instant::now())?;
                if let Some(page) =
                    self.cached_directory_page(&ns, &snapshot, after, limit, resume_after)
                {
                    let mut remainder = page.remainder(resume_after)?;
                    remainder.inodes = page
                        .remaining(resume_after)
                        .iter()
                        .map(|entry| ns.get(entry.ino))
                        .collect::<Result<_>>()?;
                    return Ok(remainder);
                }
                if !cacheable || waited {
                    break (snapshot, None);
                }
                let key = flights::Key::Page(ino, snapshot.epoch, after.into(), limit);
                match self.cold_requests.enter(key, &self.metadata) {
                    Ok(owner) => break (snapshot, owner),
                    Err(waiter) => waiter,
                }
            };
            // Only reuse a published page, rechecking this cursor's remainder.
            // Wait once: a failed, cancelled or expired LIST must not serialize
            // a succession of retries behind the original request.
            let _ = wait.changed().await;
            waited = true;
        };
        let mut selected = self
            .local_directory_entries(&snapshot.prefix, after, limit)
            .await?;
        let slurped = if cacheable {
            self.subtree_directory_entries(&snapshot.prefix, after, limit, &mut selected)
                .await?
        } else {
            None
        };
        if let Some(fetched) = slurped {
            snapshot.fetched = fetched;
        } else {
            self.remote_directory_entries(
                &snapshot.prefix,
                after,
                limit,
                snapshot.fetched,
                &mut selected,
            )
            .await?;
        }
        // Standard LIST cannot supply a safe concrete fuser type. Resolve only
        // this bounded page; extended authoritative metadata avoids these HEADs.
        self.resolve_directory_types(ino, &mut selected).await?;
        let (page, inodes) = self
            .publish_directory_page(snapshot, after, limit, selected)
            .await?;
        drop(owner);
        let mut remainder = page.remainder(resume_after)?;
        remainder.inodes = inodes;
        Ok(remainder)
    }

    fn directory_snapshot(
        &self,
        ns: &Namespace,
        ino: u64,
        check_busy: bool,
        fetched: std::time::Instant,
    ) -> Result<DirectorySnapshot> {
        let node = ns.get(ino)?;
        let state = node.state.lock().unwrap();
        if file_type(state.mode) != FileType::Directory {
            return Err(Error::Fs(libc::ENOTDIR));
        }
        if state.deleted {
            return Err(Error::Fs(libc::ENOENT));
        }
        if check_busy && (ns.is_moving(&state.key) || ns.is_deleting(&state.key)) {
            return Err(self.again("directory_binding_busy"));
        }
        let prefix = if state.key.is_empty() {
            String::new()
        } else {
            format!("{}/", state.key)
        };
        let epoch = node.directory_epoch.load(Ordering::Relaxed);
        drop(state);
        Ok(DirectorySnapshot {
            node,
            prefix,
            epoch,
            fetched,
        })
    }

    fn cached_directory_page(
        &self,
        ns: &Namespace,
        snapshot: &DirectorySnapshot,
        after: &str,
        limit: usize,
        resume_after: &str,
    ) -> Option<Arc<DirectoryPage>> {
        let page =
            self.directory_pages
                .get(&(snapshot.node.ino, snapshot.epoch, after.into(), limit))?;
        (page.fetched.elapsed() < self.config.stat_cache_ttl
            && page
                .remaining(resume_after)
                .iter()
                .all(|entry| self.directory_entry_fresh(ns, entry)))
        .then_some(page)
    }

    fn directory_entry_fresh(&self, ns: &Namespace, entry: &DirEntry) -> bool {
        // READDIR retains no lookup refs; pressure may have evicted a cached
        // child's inode or replaced its name/type after this page was recorded.
        ns.nodes.get(&entry.ino).is_some_and(|node| {
            let state = node.state.lock().unwrap();
            !state.deleted
                && ns.names.get(&state.key) == Some(&entry.ino)
                && file_type(state.mode) == entry.kind
                && (state.version > state.durable
                    || state.fetched.elapsed() < self.config.stat_cache_ttl)
        })
    }

    fn fresh_local_directory_entry(
        &self,
        ns: &Namespace,
        name: &str,
    ) -> Result<Option<DirectoryMetadata>> {
        let node = ns.named(name).unwrap();
        let state = node.state.lock().unwrap();
        if state.deleted {
            return Ok(None);
        }
        let fresh = state.version > state.durable
            || state.rename_target.is_some()
            || state.data_key.is_some()
            || state.fetched.elapsed() < self.config.stat_cache_ttl
            || file_type(state.mode) == FileType::Directory && ns.has_dirty_descendants(name);
        if !fresh {
            return Ok(None);
        }
        let charge = self
            .metadata
            .charge_with(|| std::mem::size_of::<DirectoryMetadata>() + name.len())?;
        Ok(Some(DirectoryMetadata {
            _metadata_charge: charge,
            directory: file_type(state.mode) == FileType::Directory,
            head: state.remote.clone(),
            key: Some(state.key.clone()),
            last_modified: Some(state.mtime),
            known: state.metadata_known,
            fetched: state.fetched,
        }))
    }

    async fn local_directory_entries(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<DirectorySelection> {
        let mut selected = DirectorySelection::new();
        if limit == 0 {
            return Ok(selected);
        }
        let mut cursor = Excluded(format!("{prefix}{after}"));
        loop {
            {
                let ns = self.lock_namespace();
                // Bound each critical section even when every cached child has
                // expired. Descendants are skipped by ordered seek, not visited.
                for _ in 0..128 {
                    let Some((name, _)) = ns
                        .names
                        .range::<str, _>((cursor.as_ref().map(String::as_str), Unbounded))
                        .next()
                    else {
                        return Ok(selected);
                    };
                    let Some(relative) = name.strip_prefix(prefix) else {
                        return Ok(selected);
                    };
                    if let Some((directory, _)) = relative.split_once('/') {
                        // '/' is immediately before '0' in UTF-8 byte ordering.
                        // Names such as 'a!' and 'a.' have already been visited.
                        cursor = Included(format!("{prefix}{directory}0"));
                        continue;
                    }
                    cursor = Excluded(name.to_string());
                    if !ns.is_hidden(name.as_str())
                        && let Some(entry) = self.fresh_local_directory_entry(&ns, name)?
                    {
                        selected.insert(relative.into(), entry);
                        if selected.len() >= limit {
                            return Ok(selected);
                        }
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }

    async fn subtree_directory_entries(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        selected: &mut DirectorySelection,
    ) -> Result<Option<Instant>> {
        let epoch = self.lock_namespace().epoch;
        let key = (epoch, prefix.to_owned());
        let cached = self.subtree_pages.get(&key).filter(|page| {
            page.fetched.elapsed() < self.config.stat_cache_ttl && {
                let ns = self.lock_namespace();
                page.objects.iter().all(|(key, _)| {
                    let Some(relative) = key.strip_prefix(prefix) else {
                        return true;
                    };
                    let name = relative.split('/').next().unwrap_or("");
                    ns.named(&format!("{prefix}{name}")).is_none_or(|node| {
                        let state = node.state.lock().unwrap();
                        state.version > state.durable
                            || state.fetched.elapsed() < self.config.stat_cache_ttl
                    })
                })
            }
        });
        let page = if let Some(page) = cached {
            page
        } else {
            // Go 0.43.9: one flat page at the start of readdir, then ordinary
            // delimiter pages if that response does not cover this directory.
            if !after.is_empty() {
                return Ok(None);
            }
            let fetched = Instant::now();
            let page = self
                .store
                .list_page(
                    ListReason::FlatSubtree,
                    "",
                    None,
                    None,
                    (!prefix.is_empty()).then(|| prefix.trim_end_matches('/')),
                )
                .await?;
            if !page.common_prefixes.is_empty() {
                return Err(Error::InvalidResponse(
                    "flat listing returned common prefixes".into(),
                ));
            }
            let last = page
                .objects
                .iter()
                .map(|object| object.key.as_str())
                .max()
                .unwrap_or("");
            let charge = self.metadata.charge_with(|| {
                let index_bytes = page
                    .objects
                    .iter()
                    .map(|object| {
                        object
                            .key
                            .match_indices('/')
                            .map(|(slash, _)| {
                                slash
                                    + 1
                                    + std::mem::size_of::<(u64, String)>()
                                    + crate::metadata_budget::LINKS
                            })
                            .sum::<usize>()
                    })
                    .sum::<usize>()
                    + prefix.len()
                    + std::mem::size_of::<SubtreePage>();
                page.objects.capacity()
                    * std::mem::size_of::<(crate::metadata_budget::SharedKey, DirectoryMetadata)>()
                    + index_bytes
            })?;
            let mut directories = std::collections::BTreeSet::from([prefix.to_owned()]);
            'objects: for object in &page.objects {
                for (slash, _) in object.key.match_indices('/') {
                    if directories.len() >= crate::backend::extended_list::MAX_PAGE_ENTRIES {
                        break 'objects;
                    }
                    directories.insert(object.key[..=slash].to_owned());
                }
            }
            directories.retain(|directory| {
                directory.as_str() >= prefix
                    && (page.next_token.is_none()
                        || !directory.is_empty()
                            && format!("{}0", directory.trim_end_matches('/')).as_str() <= last)
            });
            let objects = page
                .objects
                .into_iter()
                .map(|object| {
                    let (mut key, mut entry) = listed_object(object, fetched, &self.metadata)?;
                    share_listed_owners(&self.lock_namespace(), &mut key, &mut entry);
                    entry._metadata_charge.resize(self.metadata.estimate(|| {
                        std::mem::size_of::<DirectoryMetadata>() + crate::metadata_budget::LINKS
                    }))?;
                    Ok((key, entry))
                })
                .collect::<Result<Vec<_>>>()?;
            let page = Arc::new(SubtreePage {
                _metadata_charge: charge,
                fetched,
                objects,
            });
            // Do not publish speculative siblings across a concurrent mutation.
            if self.lock_namespace().epoch == epoch {
                for directory in &directories {
                    self.subtree_pages
                        .insert((epoch, directory.clone()), page.clone());
                }
                self.subtree_pages.run_pending_tasks();
            }
            if !directories.contains(prefix) {
                return Ok(None);
            }
            page
        };
        let mut remote = DirectorySelection::new();
        for (key, cached) in &page.objects {
            let Some(relative) = key.strip_prefix(prefix) else {
                continue;
            };
            let (name, metadata) = if let Some((directory, _)) = relative.split_once('/') {
                if !direct_directory_name(directory) {
                    continue;
                }
                let marker = format!("{prefix}{directory}/");
                let metadata = if *key == marker {
                    cached.try_clone(&self.metadata, key.len())?
                } else {
                    DirectoryMetadata {
                        _metadata_charge: self
                            .metadata
                            .charge(std::mem::size_of::<DirectoryMetadata>() + relative.len())?,
                        directory: true,
                        head: None,
                        last_modified: None,
                        key: None,
                        known: true,
                        fetched: page.fetched,
                    }
                };
                (directory, metadata)
            } else {
                (relative, cached.try_clone(&self.metadata, key.len())?)
            };
            if direct_directory_name(name) && name > after {
                remote.entry(name.to_owned()).or_insert(metadata);
            }
        }
        let mut ns = self.lock_namespace();
        for (name, metadata) in remote {
            if !ns.hidden(&format!("{prefix}{name}")) {
                selected.entry(name).or_insert(metadata);
                trim_directory_selection(selected, limit);
            }
        }
        Ok(Some(page.fetched))
    }

    async fn remote_directory_entries(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        fetched: std::time::Instant,
        selected: &mut DirectorySelection,
    ) -> Result<()> {
        if limit == 0 {
            return Ok(());
        }
        let mut token = None;
        let mut lookahead = false;
        let mut parent_only = false;
        let start_after = (!after.is_empty()).then(|| format!("{prefix}{after}"));
        'pages: loop {
            let page = self
                .store
                .list_page(
                    ListReason::DelimiterPage,
                    prefix,
                    Some("/"),
                    token.as_deref(),
                    start_after.as_deref(),
                )
                .await?;
            let (page_last, next_token) =
                self.select_directory_page(prefix, after, limit, page, fetched, selected)?;
            if next_token.is_none() {
                break;
            }
            token = next_token;
            if selected.len() == limit
                && let Some((last, _)) = selected.last_key_value()
                && *last <= page_last
            {
                if !ambiguous_prefixes(last, after, &page_last)
                    .any(|name| !selected.contains_key(name))
                {
                    break;
                }
                if parent_only {
                    continue;
                }
                if lookahead {
                    // Bound work for long runs of pkg-* keys: one extra wire
                    // page, then exact subtree probes rather than a full scan.
                    // Retain one boundary, the high-water key and at most one
                    // probe path. No per-character queue survives the await.
                    let Ok(_plan) = self
                        .metadata
                        .charge(2 * last.len() + page_last.len() + prefix.len() + 1)
                    else {
                        parent_only = true;
                        continue;
                    };
                    let boundary = last.clone();
                    for name in ambiguous_prefixes(&boundary, after, &page_last) {
                        if selected
                            .last_key_value()
                            .is_none_or(|(last, _)| name >= last.as_str())
                        {
                            break;
                        }
                        if selected.contains_key(name) {
                            continue;
                        }
                        let directory = format!("{prefix}{name}/");
                        let page = match self
                            .store
                            .list_page(
                                ListReason::AmbiguousPrefixProbe,
                                &directory,
                                Some("/"),
                                None,
                                None,
                            )
                            .await
                        {
                            // A policy may allow a listing only at the parent
                            // prefix. Continue its cursor, never infer absence.
                            Err(Error::Backend { code, .. }) if code == "AccessDenied" => {
                                parent_only = true;
                                continue 'pages;
                            }
                            other => other?,
                        };
                        if !page.objects.is_empty() || !page.common_prefixes.is_empty() {
                            let page = crate::backend::extended_list::ListPage {
                                common_prefixes: vec![directory],
                                objects: Vec::new(),
                                next_token: None,
                            };
                            self.select_directory_page(
                                prefix, after, limit, page, fetched, selected,
                            )?;
                        } else if page.next_token.is_some() {
                            return Err(Error::InvalidResponse(
                                "empty truncated directory probe".into(),
                            ));
                        }
                    }
                    break;
                }
                lookahead = true;
            }
        }
        Ok(())
    }

    fn select_directory_page(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        page: crate::backend::extended_list::ListPage,
        fetched: std::time::Instant,
        selected: &mut DirectorySelection,
    ) -> Result<(String, Option<String>)> {
        // Compute before removing the slash from CommonPrefixes or markers.
        let page_last = page
            .objects
            .iter()
            .map(|object| &object.key)
            .chain(&page.common_prefixes)
            .max()
            .and_then(|key| key.strip_prefix(prefix))
            .unwrap_or_default()
            .to_owned();
        // Validate the wire key but do not convert or admit a losing object's
        // metadata. Compare the projected name (without a marker slash).
        let candidate = |key: &str, selected: &DirectorySelection| -> Result<Option<String>> {
            let Some(name) = key.strip_prefix(prefix) else {
                return Err(Error::InvalidResponse("directory prefix escape".into()));
            };
            let name = name.trim_end_matches('/');
            if !direct_directory_name(name) || name <= after {
                return Ok(None);
            }
            if !crate::namespace::valid_component(name) {
                return Err(Error::Fs(libc::EINVAL));
            }
            if selected.len() == limit
                && selected
                    .last_key_value()
                    .is_some_and(|(last, _)| name >= last.as_str())
                || selected.contains_key(name)
                || self.lock_namespace().hidden(key.trim_end_matches('/'))
            {
                return Ok(None);
            }
            Ok(Some(name.to_owned()))
        };
        for object in page.objects {
            let Some(name) = candidate(&object.key, selected)? else {
                continue;
            };
            let (mut key, mut entry) = listed_object(object, fetched, &self.metadata)?;
            share_listed_owners(&self.lock_namespace(), &mut key, &mut entry);
            selected.insert(name, entry);
            trim_directory_selection(selected, limit);
        }
        for mut p in page.common_prefixes {
            let Some(name) = candidate(&p, selected)? else {
                continue;
            };
            let mut charge = self
                .metadata
                .charge(size_of::<DirectoryMetadata>() + 2 * p.len() + 128)?;
            p.truncate(p.trim_end_matches('/').len());
            let p = crate::metadata_budget::SharedKey::from_admitted(p, &mut charge)?;
            selected.insert(
                name,
                DirectoryMetadata {
                    _metadata_charge: charge,
                    directory: true,
                    head: None,
                    last_modified: None,
                    key: Some(p),
                    known: false,
                    fetched,
                },
            );
            trim_directory_selection(selected, limit);
        }
        Ok((page_last, page.next_token))
    }

    async fn resolve_directory_types(
        &self,
        ino: u64,
        selected: &mut DirectorySelection,
    ) -> Result<()> {
        let mut jobs = FuturesUnordered::new();
        let mut pending = selected
            .iter_mut()
            .filter(|(_, entry)| !entry.directory && !entry.known);
        let mut next = pending.next();
        while next.is_some() || !jobs.is_empty() {
            tokio::select! {
                completed = jobs.next(), if !jobs.is_empty() => {
                    completed.expect("admitted metadata job")?;
                }
                admitted = self.metadata_permit(), if next.is_some() => {
                    let permit = admitted?;
                    let (name, entry) = next.take().expect("selected unknown type");
                    // Admission precedes creation of each future: concurrent
                    // pages cannot accumulate per-entry semaphore waiters.
                    // Borrowed futures drop synchronously on error/cancel.
                    jobs.push(self.resolve_directory_entry(ino, name, entry, permit));
                    next = pending.next();
                }
            }
        }
        Ok(())
    }

    pub(super) async fn metadata_permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        metrics::observe(&self.diagnostics, Stage::MetadataSlots, async {
            tokio::time::timeout(
                self.config.http_timeout,
                self.metadata_slots.clone().acquire_owned(),
            )
            .await
            .map_err(|_| Error::Timeout("directory metadata admission"))?
            .map_err(|_| Error::Cancelled)
        })
        .await
    }

    async fn resolve_directory_entry(
        &self,
        ino: u64,
        name: &str,
        entry: &mut DirectoryMetadata,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<()> {
        let _permit = permit;
        let resolved = tokio::time::timeout(self.config.http_timeout, self.lookup(ino, name))
            .await
            .map_err(|_| Error::Timeout("directory metadata lookup"))??;
        let state = resolved.state.lock().unwrap();
        let charge = self
            .metadata
            .charge_with(std::mem::size_of::<DirectoryMetadata>)?;
        *entry = DirectoryMetadata {
            _metadata_charge: charge,
            directory: file_type(state.mode) == FileType::Directory,
            head: state.remote.clone(),
            key: Some(state.key.clone()),
            last_modified: Some(state.mtime),
            known: state.metadata_known,
            fetched: state.fetched,
        };
        Ok(())
    }

    async fn publish_directory_page(
        &self,
        snapshot: DirectorySnapshot,
        after: &str,
        limit: usize,
        selected: DirectorySelection,
    ) -> Result<(Arc<DirectoryPage>, Vec<Arc<Inode>>)> {
        // LIST/type resolution may have outlived previously cached pages.
        self.directory_pages.run_pending_tasks();
        let page_charge = self.metadata.charge(
            std::mem::size_of::<DirectoryPage>()
                + std::mem::size_of::<(u64, u64, String, usize)>()
                + after.len()
                + crate::metadata_budget::LINKS,
        )?;
        let ino = snapshot.node.ino;
        let mut entries = Vec::with_capacity(selected.len());
        // A pending wire page is not a reclamation victim. The existing
        // conservative per-entry charge covers this bounded owner vector too.
        let mut inodes = Vec::with_capacity(selected.len());
        let deadline = Instant::now() + self.config.request_timeout;
        for (name, mut entry) in selected {
            let entry_charge = self
                .metadata
                .charge(4 * std::mem::size_of::<DirEntry>() + name.capacity())?;
            let full = child(snapshot.prefix.trim_end_matches('/'), &name)?;
            let node = loop {
                if Instant::now() >= deadline {
                    return Err(Error::Timeout("directory metadata admission"));
                }
                let new_inode = self.lock_namespace().named(&full).is_none();
                let charge = self
                    .admit_metadata(
                        if self.metadata.enabled() {
                            Inode::metadata_estimate(&full, None)
                        } else {
                            0
                        },
                        new_inode,
                    )
                    .await?;
                let result = {
                    let mut ns = self.lock_namespace();
                    if snapshot.node.directory_epoch.load(Ordering::Relaxed) != snapshot.epoch
                        || ns.names.get(snapshot.prefix.trim_end_matches('/')) != Some(&ino)
                    {
                        return Err(self.again("directory_generation_changed"));
                    }
                    self.listed_node(&mut ns, &full, &mut entry, charge)
                };
                match result {
                    Err(Error::Fs(libc::EAGAIN)) => tokio::task::yield_now().await,
                    other => break other?,
                }
            };
            entries.push(DirEntry {
                ino: node.ino,
                name: crate::metadata_budget::MetadataString::new(name, entry_charge),
                kind: node.attr().kind,
            });
            inodes.push(node);
        }
        let page = Arc::new(DirectoryPage {
            metadata_charge: page_charge,
            fetched: snapshot.fetched,
            entries,
        });
        let ns = self.lock_namespace();
        if snapshot.node.directory_epoch.load(Ordering::Relaxed) != snapshot.epoch
            || ns.names.get(snapshot.prefix.trim_end_matches('/')) != Some(&ino)
        {
            return Err(self.again("directory_generation_changed"));
        }
        if page.fetched.elapsed() < self.config.stat_cache_ttl {
            self.directory_pages
                .insert((ino, snapshot.epoch, after.into(), limit), page.clone());
            self.directory_pages.run_pending_tasks();
        }
        Ok((page, inodes))
    }
}
