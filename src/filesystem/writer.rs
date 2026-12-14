use super::*;

impl Filesystem {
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
        let nodes = self.lock_namespace().flush_candidates();
        let (deletes, writes) =
            tokio::join!(self.reconcile_pending_deletes(), self.flush_nodes(nodes));
        deletes.and(writes)
    }

    async fn flush_nodes(&self, nodes: Vec<Arc<Inode>>) -> Result<()> {
        // Borrow these futures: cancellation drops outstanding work through
        // the normal fsync path, including multipart abort ownership.
        let mut jobs = futures_util::stream::iter(nodes.into_iter().enumerate())
            .map(|(index, node)| async move { (index, self.fsync(node.ino).await) })
            .buffer_unordered(self.config.max_flushers);
        let mut first = None;
        while let Some((index, result)) = jobs.next().await {
            if let Err(error) = result
                && first.as_ref().is_none_or(|(earlier, _)| index < *earlier)
            {
                first = Some((index, error));
            }
        }
        first.map_or(Ok(()), |(_, error)| Err(error))
    }

    /// Resolve owned ambiguous DELETEs before shutdown/retry. The retained name
    /// binding excludes recreation; only the original inode can complete it.
    pub async fn reconcile_pending_deletes(&self) -> Result<()> {
        let pending: Vec<_> = {
            let ns = self.lock_namespace();
            ns.pending_deletes
                .iter()
                .map(|(key, ino)| (key.clone(), ns.get(*ino)))
                .collect()
        };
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
