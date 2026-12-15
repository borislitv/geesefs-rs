#![forbid(unsafe_code)]
#[path = "support/disk.rs"]
mod support;
use budget::Budget;
use disk_cache::{
    Demotion, DiskKey, Funding, MAX_IDENTITY_BYTES, MAX_PAYLOAD_BYTES, PreparedDiskCache, State,
};
use support::{DEADLINE, MIB, block, key, open};
pub use support::{budget, disk_cache, error};

#[tokio::test]
async fn decoded_output_keeps_its_full_caller_charge_across_slices_and_cache_close() {
    use disk_cache::READ_WAIT_BYTES;
    for length in [19, MAX_PAYLOAD_BYTES] {
        let dir = support::directory();
        let resources = Budget::new(32 * MIB).unwrap();
        let output = Budget::new(length).unwrap();
        let credit = Budget::new(READ_WAIT_BYTES).unwrap();
        let bytes: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
        let cache = open(dir.path(), &resources).await;
        assert_eq!(
            cache.try_demote(key(0, length), block(&bytes)),
            Demotion::Admitted
        );
        cache.drain(DEADLINE).await.unwrap();
        let slot = cache
            .read_admission(credit.try_reserve(READ_WAIT_BYTES).unwrap(), DEADLINE)
            .await
            .unwrap();
        let full = slot
            .read_reserved(&key(0, length), output.try_reserve(length).unwrap())
            .await
            .unwrap();
        assert_eq!(full.as_slice(), bytes);
        assert_eq!(
            credit.used(),
            0,
            "completed worker releases bookkeeping credit"
        );
        assert_eq!(cache.stats().active_read_jobs, 0);
        assert_eq!(
            output.used(),
            length,
            "the caller, not read-work, owns the payload"
        );
        assert!(output.try_reserve(1).is_err());
        let clone = full.clone();
        let slice = full.slice(5..11).slice(1..4);
        drop(full);
        cache.close(DEADLINE).await.unwrap();
        drop(cache);
        assert_eq!(resources.used(), 0, "no engine/read-work owner remains");
        assert_eq!(clone.as_slice(), bytes);
        drop(clone);
        assert_eq!(slice.as_slice(), &bytes[6..9]);
        assert_eq!(
            output.used(),
            length,
            "a tiny view retains the complete backing charge"
        );
        assert!(output.try_reserve(1).is_err());
        drop(slice);
        assert_eq!(output.used(), 0);
        assert!(output.try_reserve(length).is_ok());
    }
}

#[tokio::test]
async fn cancelled_funded_decode_keeps_real_worker_ownership_until_completion() {
    use disk_cache::READ_WAIT_BYTES;
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let credit = Budget::new(READ_WAIT_BYTES).unwrap();
    let output = Budget::new(MAX_PAYLOAD_BYTES).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(
            key(0, MAX_PAYLOAD_BYTES),
            block(&vec![0x5c; MAX_PAYLOAD_BYTES])
        ),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    let slot = cache
        .read_admission(credit.try_reserve(READ_WAIT_BYTES).unwrap(), DEADLINE)
        .await
        .unwrap();
    let reservation = output.try_reserve(MAX_PAYLOAD_BYTES).unwrap();
    gate.hold_reads.store(true, Ordering::SeqCst);
    let reader = tokio::spawn(async move {
        slot.read_reserved(&key(0, MAX_PAYLOAD_BYTES), reservation)
            .await
    });
    tokio::time::timeout(DEADLINE, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    reader.abort();
    assert!(matches!(reader.await, Err(error) if error.is_cancelled()));
    let held = (credit.used(), output.used(), cache.stats().active_read_jobs);
    gate.hold_reads.store(false, Ordering::SeqCst);
    gate.release.add_permits(1);
    cache.close(DEADLINE).await.unwrap();
    // Check after cleanup so an ownership-fault assertion cannot strand gated I/O.
    assert_eq!(
        held,
        (READ_WAIT_BYTES, MAX_PAYLOAD_BYTES, 1),
        "the cancelled observer must not free the actual worker's credit or output"
    );
    assert_eq!(credit.used(), 0);
    assert_eq!(
        output.used(),
        0,
        "unobserved late output is destroyed, not leaked"
    );
    assert_eq!(cache.stats().active_read_jobs, 0);
    assert_eq!(cache.stats().read_operations.count, 1);
    assert_eq!(
        cache.stats().hits,
        0,
        "a cancelled caller received no decoded output"
    );
}

#[tokio::test]
async fn funded_read_queue_releases_cancelled_and_expired_waiters() {
    use disk_cache::{READ_WAIT_BYTES, ReadFallback};
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let credit = Budget::new(5 * READ_WAIT_BYTES).unwrap();
    let cache = open(dir.path(), &resources).await;
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(
            cache
                .read_admission(credit.try_reserve(READ_WAIT_BYTES).unwrap(), DEADLINE)
                .await
                .unwrap(),
        );
    }
    let queued = {
        let cache = cache.clone();
        let credit = credit.try_reserve(READ_WAIT_BYTES).unwrap();
        tokio::spawn(async move { cache.read_admission(credit, DEADLINE).await })
    };
    tokio::time::timeout(DEADLINE, async {
        while cache.stats().queued_reads != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    queued.abort();
    assert!(queued.await.is_err());
    assert_eq!(cache.stats().queued_reads, 0);
    assert_eq!(credit.used(), 4 * READ_WAIT_BYTES);
    let result = cache
        .read_admission(
            credit.try_reserve(READ_WAIT_BYTES).unwrap(),
            std::time::Duration::from_millis(10),
        )
        .await;
    assert!(matches!(result, Err(ReadFallback::Timeout)));
    assert_eq!(cache.stats().queued_reads, 0);
    assert_eq!(credit.used(), 4 * READ_WAIT_BYTES);
    assert_eq!(
        cache.stats().read_operations.count,
        0,
        "key-free waiters perform no backend I/O"
    );
    drop(held);
    assert_eq!(credit.used(), 0);
    assert_eq!(cache.stats().active_read_jobs, 0);
    let slot = cache
        .read_admission(credit.try_reserve(READ_WAIT_BYTES).unwrap(), DEADLINE)
        .await
        .unwrap();
    drop(slot);
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn timed_out_funded_read_keeps_bookkeeping_and_output_until_io_finishes() {
    use disk_cache::{READ_WAIT_BYTES, ReadFallback};
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let credit = Budget::new(READ_WAIT_BYTES).unwrap();
    let output = Budget::new(3).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    gate.hold_reads.store(true, Ordering::SeqCst);
    let slot = cache
        .read_admission(
            credit.try_reserve(READ_WAIT_BYTES).unwrap(),
            std::time::Duration::from_millis(20),
        )
        .await
        .unwrap();
    let result = slot
        .read_reserved(&key(0, 3), output.try_reserve(3).unwrap())
        .await;
    assert!(matches!(result, Err(ReadFallback::Timeout)));
    tokio::time::timeout(DEADLINE, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(credit.used(), READ_WAIT_BYTES);
    assert_eq!(output.used(), 3);
    assert_eq!(cache.stats().active_read_jobs, 1);
    assert!(cache.close(std::time::Duration::ZERO).await.is_err());
    gate.hold_reads.store(false, Ordering::SeqCst);
    gate.release.add_permits(1);
    cache.close(DEADLINE).await.unwrap();
    assert_eq!(credit.used(), 0);
    assert_eq!(output.used(), 0);
    assert_eq!(cache.stats().read_operations.count, 1);
    assert_eq!(
        cache.stats().hits,
        0,
        "late completion is not a delivered hit"
    );
}

#[tokio::test]
async fn already_admitted_records_share_one_engine_fence_and_retain_separate_results() {
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    let before = gate.waits.load(Ordering::SeqCst);
    // No yield on this current-thread runtime: all records arrive before enqueue.
    for (offset, data) in [(0, b"one"), (3, b"two"), (6, b"end")] {
        assert_eq!(
            cache.try_demote(key(offset, 3), block(data)),
            Demotion::Admitted
        );
    }
    cache.drain(DEADLINE).await.unwrap();
    let waits = gate.waits.load(Ordering::SeqCst) - before;
    assert_eq!(cache.stats().spill_operations.count, 3);
    assert_eq!(cache.stats().active_spill_jobs, 0);
    for (offset, data) in [(0, b"one"), (3, b"two"), (6, b"end")] {
        let output = Budget::new(3).unwrap();
        assert_eq!(
            cache
                .read_block(&key(offset, 3), &output)
                .await
                .unwrap()
                .as_slice(),
            data
        );
    }
    cache.close(DEADLINE).await.unwrap();
    assert_eq!(waits, 2, "one shared fence plus the explicit drain");
}

#[tokio::test]
async fn adapter_observations_follow_queued_spill_and_completed_reads() {
    use std::{os::unix::fs::MetadataExt, time::Instant};
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let output = Budget::new(3).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    gate.hold_writes();
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    // The current-thread runtime has not polled the detached enqueue task yet.
    assert_eq!(cache.stats().admitted_demotions, 1);
    assert_eq!(cache.stats().engine_offered_demotions, 0);
    assert_eq!(cache.stats().spill_operations.count, 0);
    tokio::time::timeout(DEADLINE, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let held = Instant::now();
    assert_eq!(cache.stats().engine_offered_demotions, 1);
    assert_eq!(cache.stats().spill_operations.count, 0);
    let minimum_spill_ns = held.elapsed().as_nanos() as u64;
    gate.release_writes();
    gate.release.add_permits(16);
    cache.drain(DEADLINE).await.unwrap();
    let spill = cache.stats().spill_operations;
    assert_eq!(spill.count, 1);
    assert!(spill.total_duration_ns >= minimum_spill_ns);
    assert!(spill.total_duration_ns > 0);
    assert_eq!(spill.max_duration_ns, spill.total_duration_ns);
    assert_eq!(
        cache
            .read_block(&key(0, 3), &output)
            .await
            .unwrap()
            .as_slice(),
        b"abc"
    );
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::IndexedHint
    );
    assert!(
        cache
            .read_block(&key(0, 3), &Budget::new(2).unwrap())
            .await
            .is_none()
    );
    assert!(cache.read_block(&key(4, 3), &output).await.is_none());
    let stats = cache.stats();
    println!("completed_observations={stats:?}");
    assert_eq!(
        stats.admitted_demotions, 1,
        "IndexedHint is not copy admission"
    );
    assert_eq!(stats.engine_offered_demotions, 1);
    assert_eq!(stats.spill_operations.count, 1);
    assert_eq!(stats.spill_errors, 0);
    assert_eq!(
        stats.read_operations.count, 2,
        "budget rejection is not an admitted read operation"
    );
    assert_eq!(
        (
            stats.read_operation_hits,
            stats.read_operation_misses,
            stats.read_operation_errors
        ),
        (1, 1, 0)
    );
    assert!(stats.read_operations.total_duration_ns >= stats.read_operations.max_duration_ns);
    assert!(stats.read_operations.max_duration_ns > 0);
    assert_eq!(stats.startup.startup.count, 1);
    assert_eq!(stats.startup.allocation.count, 1);
    assert_eq!(stats.startup.recovery.count, 1);
    assert!(
        stats.startup.startup.total_duration_ns
            >= stats.startup.allocation.total_duration_ns
                + stats.startup.recovery.total_duration_ns
    );
    assert_eq!(
        stats.opened_file_allocated_bytes,
        Some(
            std::fs::metadata(dir.path().join("payload-upstream-v1.cache"))
                .unwrap()
                .blocks()
                * 512
        )
    );
    cache.close(DEADLINE).await.unwrap();
    std::fs::remove_file(dir.path().join("payload-upstream-v1.cache")).unwrap();
    assert_eq!(
        cache.stats().opened_file_allocated_bytes,
        stats.opened_file_allocated_bytes,
        "the startup observation survives removal of closed owned media; stats must not scrape the path"
    );
    assert_eq!(
        cache.status().opened_file_allocated_bytes(),
        stats.opened_file_allocated_bytes
    );
}

#[tokio::test]
async fn read_io_error_is_a_completed_error_not_a_delivered_hit() {
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    gate.fail_read.store(true, Ordering::SeqCst);
    assert!(
        cache
            .read_block(&key(0, 3), &Budget::new(3).unwrap())
            .await
            .is_none()
    );
    let stats = cache.stats();
    println!("read_error_observations={stats:?}");
    assert_eq!(stats.read_operations.count, 1);
    assert_eq!(
        (
            stats.read_operation_hits,
            stats.read_operation_misses,
            stats.read_operation_errors
        ),
        (0, 0, 1)
    );
    assert_eq!((stats.hits, stats.misses), (0, 1));
    assert_eq!(stats.state, State::Bypass);
    assert!(stats.read_operations.total_duration_ns > 0);
    assert_eq!(
        stats.read_operations.total_duration_ns,
        stats.read_operations.max_duration_ns
    );
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn exact_partial_payload_roundtrip_and_full_identity_misses() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let output = Budget::new(MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    assert_eq!(cache.status().state(), State::Ready);
    assert_eq!(
        cache.try_demote(key(37, 19), block(b"independent payload")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    assert_eq!(
        cache
            .read_block(&key(37, 19), &output)
            .await
            .unwrap()
            .as_slice(),
        b"independent payload"
    );
    let writes = cache.stats().io_write_bytes;
    assert_eq!(
        cache.try_demote(key(37, 19), block(b"independent payload")),
        Demotion::IndexedHint
    );
    assert_eq!(cache.stats().copied_bytes, 0);
    assert_eq!(cache.stats().active_jobs, 0);
    assert_eq!(
        cache.stats().io_write_bytes,
        writes,
        "read/promotion/demotion must not rewrite a known disk identity"
    );
    for wrong in [
        DiskKey::new(
            b"public-test-namespacE",
            b"packages/example.rpm",
            b"opaque-ETag",
            16 * MIB as u64,
            37,
            19,
        )
        .unwrap(),
        DiskKey::new(
            b"public-test-namespace",
            b"packages/example.RPM",
            b"opaque-ETag",
            16 * MIB as u64,
            37,
            19,
        )
        .unwrap(),
        DiskKey::new(
            b"public-test-namespace",
            b"packages/example.rpm",
            b"opaque-ETAg",
            16 * MIB as u64,
            37,
            19,
        )
        .unwrap(),
        DiskKey::new(
            b"public-test-namespace",
            b"packages/example.rpm",
            b"opaque-ETag",
            16 * MIB as u64 + 1,
            37,
            19,
        )
        .unwrap(),
        key(38, 19),
        key(37, 18),
    ] {
        assert!(cache.read_block(&wrong, &output).await.is_none());
        assert_eq!(
            output.used(),
            0,
            "an identity miss releases caller output admission"
        );
        assert_eq!(cache.stats().active_read_jobs, 0);
    }
    cache.close(DEADLINE).await.unwrap();
    drop(cache);
    assert_eq!(resources.used(), 0);
    assert_eq!(output.used(), 0);
}

#[test]
fn bounded_identity_range_and_scaled_funding() {
    assert!(DiskKey::new(b"n", b"k", b"e", 1, 0, 2).is_err());
    assert!(DiskKey::new(b"n", b"k", b"e", u64::MAX, u64::MAX, 1).is_err());
    assert!(DiskKey::new(b"n", b"k", b"e", 100, 0, 0).is_err());
    assert!(DiskKey::new(&vec![1; MAX_IDENTITY_BYTES], b"k", b"e", 100, 0, 1).is_err());
    assert!(DiskKey::new(b"n", b"k", b"e", u64::MAX, 0, MAX_PAYLOAD_BYTES + 1).is_err());
    let small = Funding::derive((16 * MIB) as u64, 32 * MIB).unwrap();
    println!("small_device_funding={small:?}");
    assert!(
        small.required_bytes < 8 * MIB,
        "small cache must not inherit a GiB reserve"
    );
    assert_eq!(small.nominal_entries, 128);
    assert_eq!(
        small.fixed_bytes,
        2 * 512 * 1024 + small.recovery_bytes + MIB
    );
    assert!(Funding::derive((16 * MIB) as u64, MIB).is_err());
}

#[test]
fn nominal_index_reservation_scales_with_capacity_without_a_hidden_slot_ceiling() {
    // Explicit full-record counts, including capacities beyond the old 8M cap.
    for (capacity, entries) in [
        (1_000_000_000_000, 7_629_394),
        (1_499_999_997_952, 11_444_091),
        (2_199_023_255_552, 16_777_216),
    ] {
        let funding = Funding::derive(capacity, 64 * 1024 * MIB).unwrap();
        assert_eq!(funding.nominal_entries, entries, "capacity={capacity}");
        assert!(funding.required_bytes <= 64 * 1024 * MIB);
        assert_eq!(funding.recent_entries, 65_536);
    }
    assert!(Funding::derive(2_199_023_255_552, 1024 * MIB).is_err());
}

// The v0.1.24 allowance plus 24 additional 4 KiB scanner pages.
#[cfg(target_pointer_width = "64")]
const LARGE_CACHE_FUNDING: usize = 4_431_951_488;

#[test]
#[cfg(target_pointer_width = "64")]
fn large_cache_funding_owns_more_than_one_semaphore_request_without_allocating_media() {
    let dir = support::directory();
    let resources = Budget::new(37_308_661_760).unwrap();
    let prepared = PreparedDiskCache::prepare(dir.path(), 1_499_999_997_952).unwrap();
    let status = prepared.status();
    let funded = prepared
        .fund(&resources)
        .expect("the data lane funds the complete 1.5-TB index");
    assert_eq!(resources.used(), LARGE_CACHE_FUNDING);
    assert_eq!(status.state(), State::Prepared);
    assert!(!dir.path().join("payload-upstream-v1.cache").exists());
    funded.close();
    assert_eq!(status.state(), State::Closed);
    assert_eq!(resources.used(), 0);
    assert!(PreparedDiskCache::prepare(dir.path(), 1_499_999_997_952).is_ok());
}

#[test]
#[cfg(target_pointer_width = "64")]
fn large_cache_funding_rolls_back_partial_admission_when_other_owners_exhaust_the_lane() {
    let dir = support::directory();
    let resources = Budget::new(24 * 1024 * MIB).unwrap();
    // Leave 4 GiB + 10 bytes: the first request fits, the full funding does not.
    let held: Vec<_> = (0..5)
        .map(|_| resources.try_reserve(u32::MAX as usize - 1).unwrap())
        .collect();
    let prepared = PreparedDiskCache::prepare(dir.path(), 1_499_999_997_952).unwrap();
    let status = prepared.status();
    assert!(matches!(
        prepared.fund(&resources),
        Err(error::Error::Fs(libc::ENOMEM))
    ));
    assert_eq!(status.state(), State::Bypass);
    assert_eq!(
        resources.used(),
        21_474_836_470,
        "failed funding must release every partial credit"
    );
    assert!(!dir.path().join("payload-upstream-v1.cache").exists());
    drop(held);
    assert_eq!(resources.used(), 0);
    let funded = PreparedDiskCache::prepare(dir.path(), 1_499_999_997_952)
        .unwrap()
        .fund(&resources)
        .unwrap();
    assert_eq!(resources.used(), LARGE_CACHE_FUNDING);
    funded.close();
    assert_eq!(resources.used(), 0);
}

#[tokio::test]
async fn output_budget_and_wrong_coverage_fail_without_allocation_or_data() {
    use disk_cache::{READ_WAIT_BYTES, ReadFallback};
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    assert_eq!(cache.try_demote(key(0, 3), block(b"xx")), Demotion::Dropped);
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    let output = Budget::new(2).unwrap();
    let before_read = cache.stats().io_read_bytes;
    assert!(cache.read_block(&key(0, 3), &output).await.is_none());
    assert_eq!(
        cache.stats().io_read_bytes,
        before_read,
        "output admission precedes disk I/O"
    );
    assert_eq!(output.used(), 0);
    assert_eq!(cache.stats().active_jobs, 0);
    assert_eq!(cache.stats().copied_bytes, 0);
    let admitted = Budget::new(3).unwrap();
    let reservation = admitted.try_reserve(3).unwrap();
    let result = cache
        .read_block_reserved(&key(0, 3), reservation, DEADLINE)
        .await
        .unwrap();
    assert_eq!(result.as_slice(), b"abc");
    assert_eq!(
        admitted.used(),
        3,
        "existing admission, not a second reservation, owns output"
    );
    drop(result);
    assert_eq!(admitted.used(), 0);
    let credit = Budget::new(READ_WAIT_BYTES).unwrap();
    let before_read = cache.stats().io_read_bytes;
    for size in [2, 4] {
        let output = Budget::new(size).unwrap();
        let slot = cache
            .read_admission(credit.try_reserve(READ_WAIT_BYTES).unwrap(), DEADLINE)
            .await
            .unwrap();
        let result = slot
            .read_reserved(&key(0, 3), output.try_reserve(size).unwrap())
            .await;
        assert!(matches!(result, Err(ReadFallback::OutputCoverage)));
        assert_eq!(output.used(), 0);
        assert_eq!(credit.used(), 0);
        assert_eq!(cache.stats().active_read_jobs, 0);
        assert_eq!(
            cache.stats().io_read_bytes,
            before_read,
            "both undersized and oversized output admission must fail before disk I/O"
        );
    }
    cache.close(DEADLINE).await.unwrap();
}

#[test]
fn private_directory_and_capacity_shrink_are_nondestructive_errors() {
    let dir = support::directory();
    let lease = PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).unwrap();
    assert!(PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).is_err());
    drop(lease);
    std::fs::write(dir.path().join("foreign-media"), b"protected").unwrap();
    assert!(PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).is_err());
    assert_eq!(
        std::fs::read(dir.path().join("foreign-media")).unwrap(),
        b"protected"
    );
}

#[test]
fn unsafe_permissions_and_symlink_directories_are_rejected_before_open() {
    use std::os::unix::fs::PermissionsExt;
    let dir = support::directory();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).is_err());
    assert!(!dir.path().join(".lock").exists());
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let parent = support::directory();
    let link = parent.path().join("cache");
    std::os::unix::fs::symlink(dir.path(), &link).unwrap();
    assert!(PreparedDiskCache::prepare(&link, (16 * MIB) as u64).is_err());
    assert!(!dir.path().join("payload-upstream-v1.cache").exists());
}

#[tokio::test]
async fn sliced_backing_is_released_and_stalled_spill_is_byte_and_job_bounded() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    gate.hold_writes();
    let source = Budget::new(4 * MIB).unwrap();
    let big = source.try_reserve(4 * MIB).unwrap().zeroed();
    let slice = big.slice(0..MAX_PAYLOAD_BYTES);
    drop(big);
    assert_eq!(
        cache.try_demote(key(0, MAX_PAYLOAD_BYTES), slice),
        Demotion::Admitted
    );
    assert_eq!(
        source.used(),
        0,
        "only the exact admitted copy may cross the async boundary"
    );
    let slots = cache.funding().spill_jobs;
    for n in 1..slots {
        assert_eq!(
            cache.try_demote(
                key((n * MAX_PAYLOAD_BYTES) as u64, MAX_PAYLOAD_BYTES),
                block(&vec![n as u8; MAX_PAYLOAD_BYTES])
            ),
            Demotion::Admitted
        );
    }
    assert_eq!(
        cache.try_demote(
            key((slots * MAX_PAYLOAD_BYTES) as u64, MAX_PAYLOAD_BYTES),
            block(&vec![9; MAX_PAYLOAD_BYTES])
        ),
        Demotion::Dropped
    );
    assert_eq!(cache.stats().active_jobs, slots);
    assert_eq!(cache.stats().copied_bytes, slots * MAX_PAYLOAD_BYTES);
    assert!(matches!(
        cache.spill_admission(tokio::time::Instant::now()).await,
        Err(disk_cache::SpillDrop::Timeout)
    ));
    {
        use futures_util::FutureExt;
        let waiting = cache.spill_admission(tokio::time::Instant::now() + DEADLINE);
        assert!(waiting.now_or_never().is_none());
    }
    assert_eq!(cache.stats().copied_bytes, slots * MAX_PAYLOAD_BYTES);
    assert_eq!(cache.stats().drops, 1);
    assert!(cache.drain(std::time::Duration::ZERO).await.is_err());
    gate.release_writes();
    gate.release.add_permits(16);
    cache.drain(DEADLINE).await.unwrap();
    assert_eq!(cache.stats().copied_bytes, 0);
    assert_eq!(cache.stats().active_jobs, 0);
    for n in 0..slots {
        let output = Budget::new(MAX_PAYLOAD_BYTES).unwrap();
        let read = cache
            .read_block(
                &key((n * MAX_PAYLOAD_BYTES) as u64, MAX_PAYLOAD_BYTES),
                &output,
            )
            .await
            .expect("every healthy accepted record must survive the bounded batch");
        assert_eq!(read.as_slice(), vec![n as u8; MAX_PAYLOAD_BYTES]);
    }
    assert_eq!(
        cache.stats().spill_drops.iter().sum::<u64>(),
        cache.stats().drops
    );
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn mismatched_visible_coverage_is_discarded_not_queued_or_copied() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    let original_owner = Budget::new(100).unwrap();
    let victim = block(b"abcd").with_owner(original_owner.try_reserve(4).unwrap());
    assert_eq!(cache.try_demote(key(0, 3), victim), Demotion::Dropped);
    assert_eq!((original_owner.used(), cache.stats().copied_bytes), (0, 0));
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn cancelled_read_and_close_keep_admission_and_lock_until_real_io_finishes() {
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let output = Budget::new(MIB).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    gate.hold_reads.store(true, Ordering::SeqCst);
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let cache = cache.clone();
            let output = output.clone();
            tokio::spawn(async move {
                cache
                    .read_block_with_deadline(&key(0, 3), &output, DEADLINE)
                    .await
            })
        })
        .collect();
    tokio::time::timeout(DEADLINE, gate.entered.acquire_many(4))
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(
        cache.read_block(&key(0, 3), &output).await.is_none(),
        "saturated reads bypass rather than queue a fifth job"
    );
    gate.hold_writes();
    assert_eq!(
        cache.try_demote(key(3, 3), block(b"def")),
        Demotion::Admitted,
        "saturated readers cannot consume the separately funded spill lane"
    );
    tokio::time::timeout(DEADLINE, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    for reader in &readers {
        reader.abort();
    }
    for reader in readers {
        assert!(matches!(reader.await, Err(error) if error.is_cancelled()));
    }
    assert_eq!(
        output.used(),
        12,
        "cancelled waiter cannot free live output admission"
    );
    assert_eq!(cache.stats().active_jobs, 5);
    assert_eq!(cache.stats().active_read_jobs, 4);
    assert_eq!(cache.stats().active_spill_jobs, 1);
    assert!(cache.close(std::time::Duration::ZERO).await.is_err());
    assert_eq!(
        cache.stats().read_operations.count,
        0,
        "cancelled waiters do not finish owned I/O"
    );
    assert_eq!(cache.status().state(), State::Closing);
    assert!(PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).is_err());
    assert!(resources.used() > 0);
    gate.hold_reads.store(false, Ordering::SeqCst);
    gate.release_writes();
    gate.release.add_permits(16);
    cache.close(DEADLINE).await.unwrap();
    assert_eq!(cache.status().state(), State::Closed);
    assert_eq!(cache.stats().read_operations.count, 4);
    assert_eq!(cache.stats().read_operation_hits, 4);
    assert_eq!(cache.stats().hits, 0, "cancelled callers received no hit");
    println!("cancelled_read_observations={:?}", cache.stats());
    assert_eq!(output.used(), 0);
    assert!(PreparedDiskCache::prepare(dir.path(), (16 * MIB) as u64).is_ok());
    drop(cache);
    assert_eq!(resources.used(), 0);
}

#[tokio::test]
async fn slow_population_preserves_hits_and_resumes_without_reopening() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"old")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    gate.hold_writes();
    let slots = cache.funding().spill_jobs;
    for index in 1..=slots {
        assert_eq!(
            cache.try_demote(key(3 * index as u64, 3), block(b"mid")),
            Demotion::Admitted
        );
    }
    tokio::time::timeout(DEADLINE, gate.entered.acquire_many(slots as u32))
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(29)).await;
    tokio::task::yield_now().await;
    let before_deadline = cache.stats();
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    tokio::time::resume();
    tokio::time::timeout(DEADLINE, async {
        while cache.stats().spill_errors < slots as u64 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let output = Budget::new(6).unwrap();
    let old_hit = cache.read_block(&key(0, 3), &output).await;
    let next_key = key(3 * (slots as u64 + 1), 3);
    let extra = cache.try_demote(next_key.clone(), block(b"new"));
    let stalled = cache.stats();
    gate.release_writes();
    cache.drain(DEADLINE).await.unwrap();
    let next = cache.try_demote(next_key.clone(), block(b"new"));
    cache.drain(DEADLINE).await.unwrap();
    let new_hit = cache.read_block(&next_key, &output).await;
    cache.close(DEADLINE).await.unwrap();

    assert_eq!(
        stalled.state,
        State::Ready,
        "a slow spill disabled L2 reads"
    );
    assert_eq!(
        before_deadline.spill_errors, 0,
        "still within the spill grace period"
    );
    assert_eq!(stalled.spill_errors, slots as u64);
    assert_eq!(stalled.errors, slots as u64);
    assert_eq!(stalled.spill_operations.count, 1 + slots as u64);
    assert_eq!(
        stalled.active_spill_jobs, slots,
        "native waits still own their slots"
    );
    assert_eq!(extra, Demotion::Dropped);
    assert_eq!(stalled.spill_drops[disk_cache::SpillDrop::Jobs as usize], 1);
    assert_eq!(
        stalled.spill_drops[disk_cache::SpillDrop::Timeout as usize],
        slots as u64
    );
    assert_eq!(old_hit.unwrap().as_slice(), b"old");
    assert_eq!(next, Demotion::Admitted);
    assert_eq!(new_hit.unwrap().as_slice(), b"new");
}

#[tokio::test]
async fn optional_read_deadline_returns_miss_without_releasing_live_io_funding() {
    use std::sync::atomic::Ordering;
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let output = Budget::new(3).unwrap();
    let gate = support::EngineGate::new();
    let cache = support::gated(dir.path(), &resources, gate.clone()).await;
    assert_eq!(
        cache.try_demote(key(0, 3), block(b"abc")),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    gate.hold_reads.store(true, Ordering::SeqCst);
    assert!(
        cache
            .read_block_with_deadline(&key(0, 3), &output, std::time::Duration::ZERO)
            .await
            .is_none()
    );
    tokio::time::timeout(DEADLINE, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(output.used(), 3);
    assert_eq!(cache.stats().active_jobs, 1);
    assert_eq!(cache.stats().read_operations.count, 0);
    gate.hold_reads.store(false, Ordering::SeqCst);
    gate.release.add_permits(1);
    cache.close(DEADLINE).await.unwrap();
    assert_eq!(output.used(), 0);
    assert_eq!(
        cache.stats().hits,
        0,
        "a timed-out caller did not receive a cache hit"
    );
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.stats().read_operations.count, 1);
    assert_eq!(cache.stats().read_operation_hits, 1);
}

#[tokio::test]
async fn native_recycling_and_recent_hints_preserve_hot_payload() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let output = Budget::new(MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    let empty = cache.stats().regions;
    assert_eq!(
        (empty.total, empty.clean, empty.size_bytes),
        (16, 16, MIB as u64)
    );
    assert_eq!(
        (empty.writing, empty.evictable, empty.reclaiming),
        (0, 0, 0)
    );
    let numbered = |n: u64| {
        DiskKey::new(
            b"test",
            format!("pkg/{n}.deb").as_bytes(),
            b"etag",
            MAX_PAYLOAD_BYTES as u64,
            0,
            MAX_PAYLOAD_BYTES,
        )
        .unwrap()
    };
    assert_eq!(
        cache.try_demote(numbered(0), block(&vec![0x71; MAX_PAYLOAD_BYTES])),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    assert_eq!(
        cache.stats().recent_entries,
        0,
        "demotion is not a reference"
    );
    assert!(
        !cache.touch_validated(&numbered(9999)),
        "a hint cannot create an absent record"
    );
    for n in 1..256 {
        assert!(
            cache.touch_validated(&numbered(0)),
            "hot record lost before insertion {n}"
        );
        assert_eq!(
            cache.try_demote(numbered(n), block(&vec![n as u8; MAX_PAYLOAD_BYTES])),
            Demotion::Admitted
        );
        cache.drain(DEADLINE).await.unwrap();
        let stats = cache.stats();
        assert!(stats.recent_entries <= cache.funding().recent_entries);
        let regions = stats.regions;
        assert_eq!(
            regions.total, 16,
            "data-region capacity must not grow during reuse"
        );
        assert_eq!(
            regions.clean + regions.writing + regions.evictable + regions.reclaiming,
            16,
            "quiescent region states must partition the fixed pool at record {n}"
        );
        assert_eq!(regions.reclaiming, 0, "drain joins region reclamation");
        assert!(regions.clean < 16, "populated storage is not an empty pool");
    }
    assert_eq!(
        cache
            .read_block(&numbered(0), &output)
            .await
            .unwrap()
            .as_slice(),
        vec![0x71; MAX_PAYLOAD_BYTES]
    );
    assert!(
        cache.read_block(&numbered(1), &output).await.is_none(),
        "cold victim must be reclaimed"
    );
    assert!(
        cache.stats().region_reclaims_started > 0,
        "real capacity pressure invokes region callbacks"
    );
    assert!(
        cache.stats().regions.clean > 0,
        "completed recycling returns clean regions"
    );
    assert_eq!(
        std::fs::metadata(dir.path().join("payload-upstream-v1.cache"))
            .unwrap()
            .len(),
        (16 * MIB) as u64
    );
    cache.close(DEADLINE).await.unwrap();
    drop(cache);
    let cache = open(dir.path(), &resources).await;
    let mut recovered = 0;
    for n in 0..256 {
        if let Some(payload) = cache.read_block(&numbered(n), &output).await {
            let expected = if n == 0 { 0x71 } else { n as u8 };
            assert_eq!(payload.as_slice(), vec![expected; MAX_PAYLOAD_BYTES]);
            recovered += 1;
        }
    }
    assert!(
        recovered > 0,
        "ordinary restart must recover useful inventory"
    );
    // Reinsertion may lose some recovery addresses. Every returned record must
    // be correct and the restarted native engine must accept new population.
    assert_eq!(
        cache.try_demote(numbered(777), block(&vec![0xab; MAX_PAYLOAD_BYTES])),
        Demotion::Admitted
    );
    cache.drain(DEADLINE).await.unwrap();
    assert_eq!(
        cache
            .read_block(&numbered(777), &output)
            .await
            .unwrap()
            .as_slice(),
        vec![0xab; MAX_PAYLOAD_BYTES]
    );
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn small_records_remain_readable_beyond_the_nominal_full_record_count() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    for n in 0..2304_u64 {
        assert_eq!(
            cache.try_demote(key(n * 3, 3), block(b"abc")),
            Demotion::Admitted
        );
        cache.drain(DEADLINE).await.unwrap();
    }
    assert_eq!(cache.funding().nominal_entries, 128);
    for n in [0, 127, 128, 1024, 2303] {
        assert_eq!(
            cache
                .read_block(&key(n * 3, 3), &Budget::new(3).unwrap())
                .await
                .unwrap()
                .as_slice(),
            b"abc"
        );
    }
    cache.close(DEADLINE).await.unwrap();
    drop(cache);
    let cache = open(dir.path(), &resources).await;
    assert_eq!(
        cache
            .read_block(&key(0, 3), &Budget::new(3).unwrap())
            .await
            .unwrap()
            .as_slice(),
        b"abc"
    );
    assert_eq!(
        cache
            .read_block(&key(2303 * 3, 3), &Budget::new(3).unwrap())
            .await
            .unwrap()
            .as_slice(),
        b"abc"
    );
    cache.close(DEADLINE).await.unwrap();
}

#[tokio::test]
async fn all_referenced_capacity_pressure_still_drains_with_bounded_copy_work() {
    let dir = support::directory();
    let resources = Budget::new(32 * MIB).unwrap();
    let cache = open(dir.path(), &resources).await;
    let numbered = |n| {
        DiskKey::new(
            b"all-hot",
            format!("pkg/{n}").as_bytes(),
            b"v",
            MAX_PAYLOAD_BYTES as u64,
            0,
            MAX_PAYLOAD_BYTES,
        )
        .unwrap()
    };
    for n in 0..192 {
        // Mark every still-indexed old record, not just the eventual survivor.
        // Quotas allow loss, never unbounded copying or blocked required reads.
        for old in 0..n {
            cache.touch_validated(&numbered(old));
        }
        let outcome = cache.try_demote(numbered(n), block(&vec![n as u8; MAX_PAYLOAD_BYTES]));
        assert_ne!(outcome, Demotion::IndexedHint);
        cache.drain(DEADLINE).await.unwrap();
        assert_eq!(cache.stats().active_jobs, 0);
        assert!(cache.stats().recent_entries <= cache.funding().recent_entries);
    }
    assert!(
        cache.stats().io_write_bytes < (64 * MIB) as u64,
        "region reinsertion must not amplify this 24-MiB input without bound"
    );
    cache.close(DEADLINE).await.unwrap();
}
