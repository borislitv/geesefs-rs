use super::*;

impl Filesystem {
    /// Publish the requested result while retaining the caller-owned load future.
    /// A returned error belongs to read-ahead after a successful publication.
    pub async fn read_reply(
        &self,
        ino: u64,
        offset: u64,
        length: usize,
        ready: impl FnOnce(Result<Block>) + Send,
    ) -> Option<Error> {
        self.read_reply_inner(ino, offset, length, false, None, ready)
            .await
    }

    /// Send bytes synchronously without allowing a reply to pin its GET owner.
    pub async fn read_reply_data(
        &self,
        ino: u64,
        offset: u64,
        length: usize,
        ready: impl FnOnce(Result<&[u8]>) + Send,
    ) -> Option<Error> {
        self.read_reply_data_with_pattern(ino, offset, length, None, ready)
            .await
    }

    pub(super) async fn read_reply_data_with_pattern(
        &self,
        ino: u64,
        offset: u64,
        length: usize,
        pattern: Option<&Mutex<read::Pattern>>,
        ready: impl FnOnce(Result<&[u8]>) + Send,
    ) -> Option<Error> {
        self.read_reply_inner(
            ino,
            offset,
            length,
            true,
            pattern,
            move |result| match result {
                Ok(block) => ready(Ok(block.as_slice())),
                Err(error) => ready(Err(error)),
            },
        )
        .await
    }

    async fn read_reply_inner(
        &self,
        ino: u64,
        offset: u64,
        length: usize,
        borrow_reply: bool,
        pattern: Option<&Mutex<read::Pattern>>,
        ready: impl FnOnce(Result<Block>) + Send,
    ) -> Option<Error> {
        let mut ready = Some(ready);
        let result = self
            .read_inner(ino, offset, length, borrow_reply, pattern, &mut ready)
            .await;
        if let Some(ready) = ready {
            ready(result.map(|block| block.expect("unpublished read owns its result")));
            None
        } else {
            result.err()
        }
    }

    pub async fn read(&self, ino: u64, offset: u64, length: usize) -> Result<Block> {
        Ok(self
            .read_inner(
                ino,
                offset,
                length,
                false,
                None,
                &mut None::<fn(Result<Block>)>,
            )
            .await?
            .expect("a read without early publication retains its result"))
    }

    pub(super) async fn read_inner(
        &self,
        ino: u64,
        offset: u64,
        length: usize,
        borrow_reply: bool,
        pattern: Option<&Mutex<read::Pattern>>,
        ready: &mut Option<impl FnOnce(Result<Block>) + Send>,
    ) -> Result<Option<Block>> {
        if length > MAX_IO {
            return Err(Error::Fs(libc::EINVAL));
        }
        let node = self.node(ino)?;
        let (size, clean, generation, version, etag, path, mut single_buffer) = {
            let state = node.state.lock().unwrap();
            if state.deleted {
                return Err(Error::Fs(libc::ENOENT));
            }
            (
                state.size,
                state.version == state.durable,
                read::generation(state.version, state.remote.as_ref()),
                state.version,
                state.remote.as_ref().map(|remote| remote.etag.clone()),
                state.key.clone(),
                state.version == state.durable
                    && state.extents.is_empty()
                    && state.remote.is_some()
                    && state.visible_remote_size >= state.size,
            )
        };
        let length = length.min(size.saturating_sub(offset) as usize);
        // Track every nonempty caller read, including cache hits. Backend misses
        // are not the access stream: skipping hits turns contiguous kernel reads
        // into apparent seeks at the next read-ahead boundary.
        let pattern = pattern.unwrap_or(&node.pattern);
        let window = if length > 0 {
            pattern
                .lock()
                .unwrap()
                .prefetch(offset, length, &self.config)
        } else {
            0
        };
        if !read::current(&node, generation) {
            return Err(self.again("read_generation_after_admission"));
        }
        if length == 0 {
            return self.admit(0).await?.copy(&[]).map(Some);
        }
        // Without persistent eligibility, optional bytes have nowhere to live
        // after this request. Do not download and discard a speculative tail.
        // The regex is immutable. Classify once outside all locks and bind the
        // answer to the same charged key at snapshot and population time.
        let selected_path = self.disk_funding_bytes > 0
            && self
                .config
                .disk_cache_regex
                .as_ref()
                .is_some_and(|regex| regex.matches(&format!("/{path}")));
        let accepts_prefetch = || {
            clean
                && selected_path
                && matches!(
                    self.disk_cache_state(),
                    Some(crate::disk_cache::State::Prepared | crate::disk_cache::State::Ready)
                )
                && self
                    .check_disk_population(&node, generation, &path, &|_| ())
                    .is_ok()
        };
        let budgets = self.effective_budgets();
        let window_limit = if single_buffer {
            budgets.max_effective_window_bytes
        } else {
            budgets.max_overlay_window_bytes
        };
        // FUSE may issue neighboring reads before the first window completes.
        // Waiting readers must not reserve another whole window and evict the
        // very fill they can reuse. Recheck after wakeup and after taking ownership.
        let (fill, range) = 'fill: loop {
            // An overlapping fill can start recovery while we are subscribed.
            let plan = read::ReadPlan::new(
                offset..offset + length as u64,
                size,
                if accepts_prefetch() { window } else { 0 },
                window_limit,
                budgets.read_parallel_chunk_bytes.max(1),
            );
            let admission = read::start_fill(&node, generation, &plan, pattern);
            match admission {
                read::FillAdmission::Leader(owner, range) => {
                    self.diagnostics.debug("read_fill", || {
                        serde_json::json!({
                            "role": "leader", "offset": range.start, "bytes": range.end - range.start,
                        })
                    });
                    break (owner, range);
                }
                read::FillAdmission::Wait(mut waiting) => {
                    self.diagnostics.debug("read_fill", || {
                        serde_json::json!({
                            "role": "follower", "offset": offset, "bytes": length,
                        })
                    });
                    let mut reply = None;
                    loop {
                        if !read::current(&node, generation) {
                            return Err(self.again("read_generation_after_fill_wait"));
                        }
                        let progress = *waiting.progress.borrow();
                        // A follower must not take permits needed by a producer
                        // still flushing/admitting. Once fully admitted, retain
                        // output credit so published chunks cannot pin an older
                        // FIFO waiter while this follower queues for output.
                        if progress != read::FillProgress::Admitting {
                            if reply.is_none() {
                                reply = Some(match self.data.try_reserve(length) {
                                    Ok(reply) => reply,
                                    Err(Error::Fs(libc::ENOMEM)) => {
                                        drop(waiting);
                                        drop(self.admit(length).await?);
                                        continue 'fill;
                                    }
                                    Err(error) => return Err(error),
                                });
                            }
                            if let Some(block) =
                                waiting.read(offset, length, reply.as_mut().unwrap())
                            {
                                self.read_metrics.cache_hit(length);
                                return Ok(Some(block));
                            }
                        }
                        if progress == read::FillProgress::Done {
                            break;
                        }
                        metrics::observe(&self.diagnostics, Stage::FillWait, async {
                            let _ = tokio::time::timeout(
                                self.config.request_timeout,
                                waiting.progress.changed(),
                            )
                            .await
                            .map_err(|_| Error::Timeout("overlapping read fill"))?;
                            Ok(())
                        })
                        .await?;
                    }
                }
            }
        };
        let mut start = range.start;
        let mut prefetch = (range.end - range.start) as usize;
        // Atomically admit all payload/GET/output buffers before the first
        // allocation; otherwise competing readers could each pin half a lane.
        let (charge, snapshot) = loop {
            let charge = self
                .admit(
                    (if single_buffer { 1 } else { 2 }) * prefetch
                        + length
                        + if single_buffer && selected_path {
                            read::disk_window_admission(start, start + prefetch as u64, size)
                                + self.disk_gap_pipeline_bytes(read::disk_coverage(
                                    start,
                                    start + prefetch as u64,
                                    size,
                                ))
                        } else {
                            0
                        },
                )
                .await?;
            // Capture payload owners only after admission. Pinning dirty extents
            // while waiting for their own permits would deadlock a pressured read.
            let snapshot = read::snapshot(&node)?;
            if prefetch > length && (snapshot.key != path || !accepts_prefetch()) {
                // Return the speculative credit before admitting a smaller
                // request. No source was started or hint recorded yet.
                drop(snapshot);
                drop(charge);
                start = offset;
                prefetch = length;
                continue;
            }
            let available = (snapshot.size.saturating_sub(start)).min(prefetch as u64) as usize;
            if single_buffer && !write::remote_only(&snapshot, start, available) {
                drop(snapshot);
                drop(charge);
                single_buffer = false;
                start = offset;
                prefetch = length;
                continue;
            }
            // A clean L2 plan includes short-EOF disk coverage for the original
            // size/generation. Admission can flush writers while it waits: drop
            // obsolete admission and let the caller retry before any splits.
            // Dirty-overlay replanning above and RAM-only reads stay unchanged.
            if single_buffer
                && self.disk_funding_bytes > 0
                && (snapshot.size != size
                    || read::generation(snapshot.version, snapshot.remote.as_ref()) != generation)
            {
                return Err(self.again("read_generation_after_window_admission"));
            }
            break (charge, Arc::new(snapshot));
        };
        if prefetch > length {
            pattern
                .lock()
                .unwrap()
                .record_window(generation, start..start + prefetch as u64);
        }
        fill.admitted();
        let cacheable = clean
            && snapshot.version == version
            && snapshot.remote.as_ref().map(|head| head.etag.clone()) == etag;
        self.load_window(
            read::Window {
                selected_path: selected_path && snapshot.key == path,
                snapshot,
                range: start..start + prefetch as u64,
                charge,
                single_buffer,
                cache_key: cacheable.then_some((ino, generation)),
                fill,
            },
            offset,
            length,
            borrow_reply,
            ready,
        )
        .await
    }

    async fn load_window(
        &self,
        window: read::Window,
        offset: u64,
        length: usize,
        borrow_reply: bool,
        ready: &mut Option<impl FnOnce(Result<Block>) + Send>,
    ) -> Result<Option<Block>> {
        let read::Window {
            snapshot,
            range,
            mut charge,
            single_buffer,
            cache_key,
            selected_path,
            fill,
        } = window;
        let deadline = self.config.request_timeout.min(Duration::from_millis(250));
        let mut population_wait = deadline;
        let disk = if !selected_path && self.disk_funding_bytes > 0 {
            self.record_disk_decision(read::DiskDecision::Excluded);
            None
        } else if let Some((_, generation)) = cache_key.filter(|_| {
            single_buffer
                && self.disk_funding_bytes > 0
                && range.start < range.end.min(snapshot.size)
        }) {
            self.disk_read_window(
                fill.node().clone(),
                generation,
                snapshot.clone(),
                &mut charge,
                tokio::time::Instant::now() + deadline,
            )
            .await
        } else {
            if self.disk_funding_bytes > 0 {
                self.record_disk_decision(read::DiskDecision::Window);
            }
            None
        };
        let disk_reserved = disk.is_some();
        // At most max_requests range tasks coexist. Their fixed metadata pool
        // is admitted atomically with the window and shared, not re-reserved for
        // each hole/task turnover. Clones keep it funded through task cancellation.
        let pipeline_funding = disk_reserved.then(|| {
            Arc::new(
                charge.split(self.disk_gap_pipeline_bytes(read::disk_coverage(
                    range.start,
                    range.end,
                    snapshot.size,
                ))),
            )
        });
        let chunk = self.effective_budgets().read_parallel_chunk_bytes.max(1);
        let mut output = charge.split(length);
        // The snapshot may have shrunk while admission flushed another generation.
        let available = length.min(snapshot.size.saturating_sub(offset) as usize);
        let mut reply = Some(output.split(available));
        drop(output);
        let mut result = if available == 0 {
            Some(reply.take().expect("empty reply admission").zeroed())
        } else {
            None
        };
        let mut remaining = available;
        let mut delivered = metrics::ReadBytes::default();
        if remaining == 0
            && let Some(ready) = ready.take()
        {
            ready(Ok(result.take().expect("empty requested result")));
        }
        let end = range.end.min(snapshot.size);
        let mut tasks = tokio::task::JoinSet::new();
        let (sender, mut chunks) = tokio::sync::mpsc::channel(self.config.max_requests);
        let mut next = range.start;
        let mut source_error = None;
        'receive: while next < end || !tasks.is_empty() || !chunks.is_empty() {
            while next < end && tasks.len() < self.config.max_requests {
                let at = next;
                let mut amount = (end - next).min(chunk as u64) as usize;
                if disk_reserved && next + (amount as u64) < end {
                    let aligned_end = (next + amount as u64) / read::READ_BLOCK_BYTES as u64
                        * read::READ_BLOCK_BYTES as u64;
                    if aligned_end > next {
                        amount = (aligned_end - next) as usize;
                    }
                }
                next += amount as u64;
                let mut owner = charge.split((if single_buffer { 1 } else { 2 }) * amount);
                let disk_charge = disk_reserved
                    .then(|| charge.split(read::disk_window_admission(at, next, snapshot.size)));
                let disk = disk.clone();
                let node = fill.node().clone();
                let generation = cache_key.map(|(_, generation)| generation);
                let (store, snapshot) = (self.store.clone(), snapshot.clone());
                let metrics = self.read_metrics.clone();
                let diagnostics = self.diagnostics.clone();
                let context = metrics::context();
                let sender = sender.clone();
                let pipeline_funding = pipeline_funding.clone();
                tasks.spawn(metrics::scope(context, async move {
                    let _pipeline_funding = pipeline_funding;
                    metrics.fill_jobs.inc();
                    let result = async {
                        let local = Budget::new(2 * amount)?;
                        let output =
                            crate::backend::RangeSink::new(sender.clone(), owner.split(amount))
                                .with_diagnostics(diagnostics);
                        if single_buffer {
                            if let (Some(disk), Some(admission), Some(generation)) =
                                (disk, disk_charge, generation)
                            {
                                return read::load_disk_range(
                                    &store,
                                    &snapshot,
                                    at..at + amount as u64,
                                    &local,
                                    &output,
                                    &sender,
                                    read::DiskRange {
                                        disk,
                                        node,
                                        generation,
                                        admission,
                                        deadline,
                                    },
                                )
                                .await;
                            }
                            store
                                .read_range_chunks(
                                    &snapshot.key,
                                    at,
                                    amount,
                                    &snapshot
                                        .remote
                                        .as_ref()
                                        .expect("clean remote snapshot")
                                        .read_head(),
                                    &local,
                                    &output,
                                )
                                .await
                        } else {
                            let block =
                                write::materialize(&store, &snapshot, at, amount, &local).await?;
                            output.send(at, block).await
                        }
                    }
                    .await;
                    if result.is_err() {
                        metrics.fill_errors.inc();
                    }
                    (at, result)
                }));
            }
            let completed = tokio::select! {
                // A producer can finish with a late body error after enqueueing
                // valid requested bytes. Process those bytes before its result.
                biased;
                value = chunks.recv(), if !chunks.is_empty() || !tasks.is_empty() => {
                    Some(value.expect("window retains its delivery sender"))
                }
                completed = tasks.join_next(), if !tasks.is_empty() => {
                    let (at, outcome) = match completed.expect("nonempty read task set") {
                        Ok(value) => value,
                        Err(_) => {
                            tasks.abort_all();
                            while tasks.join_next().await.is_some() {}
                            return Err(Error::Cancelled);
                        }
                    };
                    if let Err(error) = outcome {
                        let chunk_end = (at + chunk as u64).min(end);
                        if at >= offset + available as u64 || chunk_end <= offset {
                            // Optional read-ahead cannot cancel a healthy requested
                            // dependency, irrespective of completion order.
                            source_error.get_or_insert(error);
                            continue;
                        }
                        tasks.abort_all();
                        while tasks.join_next().await.is_some() {}
                        if remaining == 0 {
                            // Preserve the observable late error, but allow the
                            // validated, already-delivered prefix to populate
                            // after source consumption has stopped.
                            source_error = Some(error);
                            break 'receive;
                        }
                        return Err(error);
                    }
                    None
                }
            };
            let Some((at, block)) = completed else {
                continue;
            };
            if block.is_disk_origin() {
                self.disk_read_bytes
                    .fetch_add(block.as_slice().len() as u64, Ordering::Relaxed);
            } else if single_buffer {
                self.read_metrics
                    .remote_bytes
                    .inc_by(block.as_slice().len() as u64);
            }
            let left = at.max(offset);
            let right = (at + block.as_slice().len() as u64).min(offset + available as u64);
            if right > left {
                let bytes = right - left;
                if !single_buffer {
                    delivered.overlay += bytes;
                } else if block.is_disk_origin() {
                    delivered.l2 += bytes;
                } else {
                    delivered.remote += bytes;
                }
                if borrow_reply && remaining == available && right - left == available as u64 {
                    // The delivered immutable owner already covers the reply.
                    // Retain its complete backing charge instead of allocating a copy.
                    result = Some(block.slice((left - at) as usize..(right - at) as usize));
                    drop(reply.take());
                } else {
                    result
                        .get_or_insert_with(|| {
                            reply.take().expect("composed reply admission").zeroed()
                        })
                        .as_mut_slice()
                        [(left - offset) as usize..(right - offset) as usize]
                        .copy_from_slice(
                            &block.as_slice()[(left - at) as usize..(right - at) as usize],
                        );
                }
                remaining -= (right - left) as usize;
            }
            if remaining == 0
                && let Some(ready) = ready.take()
            {
                self.read_metrics.completed(std::mem::take(&mut delivered));
                ready(Ok(result.take().expect("completed requested result")));
            }
            if cache_key.is_some_and(|(_, generation)| read::current(fill.node(), generation)) {
                // Subscribed readers share only this active producer's validated
                // immutable owners. The registry removes them at producer exit.
                fill.publish(at, block);
            }
        }
        // Consume all required/source tasks before optional population can wait.
        // FillGuard already owns the admitted published chunks for subscribers;
        // walk those owners one at a time, without another payload/work ledger or
        // holding its mutex across qualification/admission/I/O waits.
        if let Some((_, generation)) = cache_key.filter(|_| selected_path)
            && matches!(
                self.disk_cache_state(),
                Some(crate::disk_cache::State::Prepared | crate::disk_cache::State::Ready)
            )
        {
            let mut from = range.start;
            while !population_wait.is_zero() {
                let Some((at, block)) = fill.published_chunk(from) else {
                    break;
                };
                let started = tokio::time::Instant::now();
                self.populate_disk(
                    fill.node(),
                    generation,
                    &snapshot.key,
                    at,
                    &block,
                    started + population_wait,
                )
                .await;
                population_wait = population_wait.saturating_sub(started.elapsed());
                from = at + block.as_slice().len() as u64;
            }
        }
        if let Some(error) = source_error {
            return Err(error);
        }
        if result.is_some() {
            self.read_metrics.completed(delivered);
        }
        Ok(result)
    }
}
