use super::*;

type PendingDeletes = Vec<(String, Result<Arc<Inode>>)>;

fn pending_deletes(ns: &Namespace) -> PendingDeletes {
    ns.pending_deletes
        .iter()
        .map(|(key, ino)| (key.clone(), ns.get(*ino)))
        .collect()
}

impl Filesystem {
    pub async fn fsync(&self, ino: u64) -> Result<()> {
        self.fsync_before(ino, None).await
    }

    async fn fsync_before(
        &self,
        ino: u64,
        before: Option<&mut write::BeforeMutation<'_>>,
    ) -> Result<()> {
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
        self.flush_node_locked_before(&node, before).await
    }

    pub(super) async fn flush_node_locked_before(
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
        // A pending DELETE owns its subtree for the entire sweep, even when
        // reconciliation fails. fsync rechecks intervening moves and deletes.
        let (pending, nodes) = {
            let ns = self.lock_namespace();
            (pending_deletes(&ns), ns.flush_candidates())
        };
        let (deletes, writes) = tokio::join!(self.retry_deletes(pending), self.flush_nodes(nodes));
        deletes.and(writes)
    }

    async fn flush_nodes(&self, nodes: Vec<Arc<Inode>>) -> Result<()> {
        // Borrow these futures: cancellation drops outstanding work through
        // the normal fsync path, including multipart abort ownership.
        let mut jobs = futures_util::stream::iter(nodes.into_iter().enumerate())
            .map(|(index, node)| async move {
                let mut attempted = false;
                let result = self
                    .fsync_before(
                        node.ino,
                        Some(&mut || {
                            attempted = true;
                            Ok(())
                        }),
                    )
                    .await;
                (index, node, attempted, result)
            })
            .buffer_unordered(self.config.max_flushers);
        let mut first = None;
        let mut record = |index, result| {
            if let Err(error) = result
                && first.as_ref().is_none_or(|(earlier, _)| index < *earlier)
            {
                first = Some((index, error));
            }
        };
        let mut deferred = Vec::new();
        while let Some((index, node, attempted, result)) = jobs.next().await {
            if !attempted
                && self.metadata.enabled()
                && self.config.max_flushers > 1
                && matches!(result, Err(Error::Fs(libc::ENOMEM)))
            {
                deferred.push((index, node));
            } else {
                record(index, result);
            }
        }
        // A sibling may have held the request's temporary metadata headroom.
        // Retry once in order, never replay a possibly applied mutation.
        deferred.sort_unstable_by_key(|(index, _)| *index);
        for (index, node) in deferred {
            record(index, self.fsync(node.ino).await);
        }
        first.map_or(Ok(()), |(_, error)| Err(error))
    }

    /// Resolve owned ambiguous DELETEs before shutdown/retry. The retained name
    /// binding excludes recreation; only the original inode can complete it.
    pub async fn reconcile_pending_deletes(&self) -> Result<()> {
        let pending = pending_deletes(&self.lock_namespace());
        self.retry_deletes(pending).await
    }

    async fn retry_deletes(&self, pending: PendingDeletes) -> Result<()> {
        let mut first = Ok(());
        for (key, node) in pending {
            let result = match node {
                Ok(node) => {
                    let directory = node.attr().kind == FileType::Directory;
                    self.unlink_node(node, key, directory, None).await
                }
                Err(error) => Err(error),
            };
            first = first.and(result);
        }
        first
    }
}
