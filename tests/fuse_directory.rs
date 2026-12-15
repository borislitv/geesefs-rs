//! Explicit native tests: never silently pass when a requested FUSE mount fails.
mod support;

use geesefs_rs::filesystem::Filesystem;
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use support::{MemoryStore, native::mounted};

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_du_traverses_a_small_subtree_with_one_flat_page() {
    let store = MemoryStore::new();
    store.seed("a/one", b"x");
    store.seed("b/sub/two", &[b'y'; 513]);
    store.seed("c/link", b"contents");
    store
        .objects
        .lock()
        .unwrap()
        .get_mut("c/link")
        .unwrap()
        .metadata
        .insert("--symlink-target".into(), "../a/one".into());
    let fs = store.filesystem(16);
    mounted(fs, |path| {
        let output = std::process::Command::new("timeout")
            .args(["15s", "du", "-s", "--block-size=1"])
            .arg(path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output);
        assert!(output.stderr.is_empty(), "{:?}", output);
        // Three object bodies occupy 1 + 2 + 1 blocks; synthetic directories
        // retain the existing zero-block accounting.
        assert_eq!(
            String::from_utf8(output.stdout)
                .unwrap()
                .split_whitespace()
                .next(),
            Some("2048")
        );
        assert_eq!(
            std::fs::read_link(path.join("c/link")).unwrap(),
            Path::new("../a/one")
        );
        assert_eq!(std::fs::read(path.join("b/sub/two")).unwrap(), [b'y'; 513]);
    });
    // A native mount can also receive unrelated desktop trash probes. Check
    // every request in the synthetic namespace, including the root listing.
    let in_fixture = |key: &str| {
        key.is_empty()
            || ["a", "b", "c"]
                .iter()
                .any(|root| key == *root || key.starts_with(&format!("{root}/")))
    };
    assert_eq!(
        store
            .list_requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(prefix, _)| in_fixture(prefix))
            .cloned()
            .collect::<Vec<_>>(),
        [("".into(), None)]
    );
    assert!(
        store
            .head_keys
            .lock()
            .unwrap()
            .iter()
            .all(|key| !in_fixture(key))
    );
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn concurrent_receivers_preserve_lookup_read_write_and_unmount_bytes() {
    use std::io::Write;

    let store = MemoryStore::new();
    store.seed("shared", b"independent read bytes");
    mounted(store.filesystem(32), |path| {
        std::thread::scope(|scope| {
            let start = Arc::new(std::sync::Barrier::new(4));
            let mut threads = Vec::new();
            for worker in 0..4 {
                let start = start.clone();
                threads.push(scope.spawn(move || {
                    start.wait();
                    for generation in 0..16 {
                        assert_eq!(
                            std::fs::read(path.join("shared")).unwrap(),
                            b"independent read bytes"
                        );
                        let names = std::fs::read_dir(path)
                            .unwrap()
                            .map(|entry| entry.unwrap().file_name())
                            .collect::<Vec<_>>();
                        assert!(names.iter().any(|name| name == "shared"));
                        let file = path.join(format!("worker-{worker}"));
                        let renamed = path.join(format!("renamed-{worker}"));
                        let bytes = format!("worker {worker}, generation {generation}");
                        let mut handle = std::fs::File::create(&file).unwrap();
                        handle.write_all(bytes.as_bytes()).unwrap();
                        handle.sync_all().unwrap();
                        drop(handle);
                        std::fs::rename(&file, &renamed).unwrap();
                        assert_eq!(std::fs::read(&renamed).unwrap(), bytes.as_bytes());
                        std::fs::remove_file(&renamed).unwrap();
                    }
                    std::fs::write(
                        path.join(format!("durable-{worker}")),
                        b"durable after unmount",
                    )
                    .unwrap();
                }));
            }
            for thread in threads {
                thread.join().unwrap();
            }
        });
    });
    for worker in 0..4 {
        assert_eq!(
            store.bytes(&format!("durable-{worker}")),
            b"durable after unmount"
        );
        assert!(
            !store
                .objects
                .lock()
                .unwrap()
                .contains_key(&format!("worker-{worker}"))
        );
        assert!(
            !store
                .objects
                .lock()
                .unwrap()
                .contains_key(&format!("renamed-{worker}"))
        );
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn a_contended_inode_read_does_not_block_unrelated_receiver_work() {
    use std::{io::Read, os::unix::fs::MetadataExt, sync::mpsc};

    let store = MemoryStore::new();
    store.seed("slow", b"independent slow bytes");
    store.seed("fast", b"independent fast bytes");
    let mut config = MemoryStore::config(32);
    config.read_only_direct_io = true;
    config.mount_options.push("ro".into());
    let fs = Filesystem::new(config, store).unwrap();
    mounted(fs.clone(), |path| {
        let mut slow = std::fs::File::open(path.join("slow")).unwrap();
        let fast = path.join("fast");
        std::fs::metadata(&fast).unwrap();
        let node = fs.node(slow.metadata().unwrap().ino()).unwrap();
        // Model a preempted owner of a real inode critical section. The unrelated
        // xattr needs no inode/backend lock; it must still reach the receiver.
        let guard = node.state.lock().unwrap();
        std::thread::scope(|scope| {
            let (thread_sender, thread_receiver) = mpsc::channel();
            let reader = scope.spawn(move || {
                thread_sender
                    .send(std::fs::read_link("/proc/thread-self").unwrap())
                    .unwrap();
                let mut bytes = [0_u8; b"independent slow bytes".len()];
                slow.read_exact(&mut bytes).unwrap();
                assert_eq!(&bytes, b"independent slow bytes");
            });
            let thread = thread_receiver
                .recv_timeout(Duration::from_secs(2))
                .unwrap();
            let wchan = Path::new("/proc").join(thread).join("wchan");
            let deadline = Instant::now() + Duration::from_secs(2);
            let queued = loop {
                let state = std::fs::read_to_string(&wchan).unwrap_or_default();
                if state.contains("request_wait") || state.contains("fuse") {
                    break true;
                }
                if Instant::now() >= deadline {
                    break false;
                }
                std::thread::yield_now();
            };
            let (sender, receiver) = mpsc::channel();
            let probe = scope.spawn(move || {
                let mut value = [0_u8; 128];
                sender
                    .send(
                        rustix::fs::getxattr(&fast, "geesefs", &mut value[..])
                            .map(|length| value[..length].to_vec()),
                    )
                    .unwrap();
            });
            let result = receiver.recv_timeout(Duration::from_secs(2));
            drop(guard);
            reader.join().unwrap();
            probe.join().unwrap();
            assert!(
                queued,
                "fixture must observe the slow FUSE request queued in the kernel"
            );
            assert_eq!(
                result.unwrap().unwrap(),
                env!("CARGO_PKG_VERSION").as_bytes()
            );
        });
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_xattr_control_names_and_disabled_attributes_preserve_errors() {
    use std::os::unix::ffi::OsStrExt;
    for disabled in [false, true] {
        let store = MemoryStore::new();
        store.seed("file", b"unchanged bytes");
        let mut config = MemoryStore::config(16);
        config.disable_xattr = disabled;
        let reserved = format!("user.{}", config.symlink_attr);
        mounted(Filesystem::new(config, store.clone()).unwrap(), |path| {
            let file = path.join("file");
            let mut value = [0_u8; 128];
            assert_eq!(
                rustix::fs::getxattr(&file, "geesefs", &mut value[..0]).unwrap(),
                env!("CARGO_PKG_VERSION").len()
            );
            assert_eq!(
                rustix::fs::getxattr(&file, reserved.as_str(), &mut value[..]),
                Err(rustix::io::Errno::NODATA)
            );
            assert_eq!(
                rustix::fs::getxattr(
                    &file,
                    std::ffi::OsStr::from_bytes(b"user.\xff"),
                    &mut value[..]
                ),
                Err(rustix::io::Errno::ILSEQ)
            );
            let expected = if disabled {
                rustix::io::Errno::OPNOTSUPP
            } else {
                rustix::io::Errno::NODATA
            };
            assert_eq!(
                rustix::fs::getxattr(&file, "user.missing", &mut value[..]),
                Err(expected)
            );
        });
        assert_eq!(store.bytes("file"), b"unchanged bytes");
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn plus_pages_deliver_attributes_and_lookup_ownership_without_overlapping_lists() {
    let store = MemoryStore::new();
    for number in 0..8192 {
        store.seed(&format!("{number:04}"), b"independent bytes");
    }
    let fs = store.filesystem(16);
    mounted(fs.clone(), |path| {
        let mut names = std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(
            names,
            (0..8192).map(|n| format!("{n:04}")).collect::<Vec<_>>()
        );
        let references = fs
            .namespace
            .lock()
            .unwrap()
            .nodes
            .values()
            .map(|node| (node.ino, node.state.lock().unwrap().lookups))
            .collect::<Vec<_>>();
        assert_eq!(references.iter().filter(|(ino, _)| *ino != 1).count(), 8192);
        assert!(
            references.iter().all(|(_, count)| *count == 1),
            "READDIRPLUS must deliver exactly one lookup reference per entry"
        );
        assert_eq!(
            fs.node(1).unwrap().state.lock().unwrap().lookups,
            1,
            "Linux does not acquire lookup references for dot entries"
        );
        let requests = store.list_requests.lock().unwrap();
        let root_requests = requests
            .iter()
            .filter(|(prefix, _)| prefix.is_empty())
            .cloned()
            .collect::<Vec<_>>();
        // The initial flat probe cannot cover this directory. Ordinary LIST
        // needs nine <=1000-name pages plus EOF, independent of kernel frames.
        let mut expected = vec![(String::new(), None)];
        expected.extend(std::iter::repeat_n((String::new(), Some("/".into())), 10));
        assert_eq!(
            root_requests, expected,
            "kernel frames must not split backend pages into overlapping LIST requests"
        );
        drop(requests);
        for name in &names {
            assert_eq!(std::fs::metadata(path.join(name)).unwrap().len(), 17);
        }
        assert_eq!(
            store.head_starts.load(Ordering::Relaxed),
            0,
            "authoritative listing attributes must not cause per-name HEADs"
        );
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn failed_plus_buffer_does_not_transfer_unsent_lookup_references() {
    let store = MemoryStore::new();
    for number in 0..5 {
        store.seed(&format!("{number:04}"), b"data");
    }
    store.seed("z-directory/child", b"data");
    // A complete flat page authoritatively establishes the implicit directory
    // without a child LIST. Force pagination so the injected LIST is required
    // after the regular entries have been buffered in the same PLUS reply.
    store.page_size.store(5, Ordering::Relaxed);
    *store.failed_list_prefix.lock().unwrap() = Some("z-directory/".into());
    let fs = store.filesystem(16);
    mounted(fs.clone(), |path| {
        let result = std::fs::read_dir(path)
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>();
        assert!(
            result.is_err(),
            "a failed metadata fetch must not publish a partial PLUS buffer"
        );
        assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EIO));
        assert!(
            store
                .list_requests
                .lock()
                .unwrap()
                .contains(&("z-directory/".into(), Some("/".into()))),
            "the dependency failure must actually be reached"
        );
        let references = fs
            .namespace
            .lock()
            .unwrap()
            .nodes
            .values()
            .filter(|node| node.ino != 1)
            .map(|node| node.state.lock().unwrap().lookups)
            .collect::<Vec<_>>();
        assert!(!references.is_empty());
        assert!(
            references.iter().all(|count| *count == 0),
            "no reference may escape an errored reply, even for earlier buffered names"
        );
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn a_cached_lookup_does_not_restart_the_kernel_attribute_ttl() {
    let store = MemoryStore::new();
    store.seed("file", b"old");
    let mut config = MemoryStore::config(16);
    config.stat_cache_ttl = Duration::from_secs(4);
    let fs = Filesystem::new(config, store.clone()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let node = runtime.block_on(fs.lookup(1, "file")).unwrap();
    mounted(fs.clone(), |path| {
        node.state.lock().unwrap().fetched = Instant::now() - Duration::from_secs(3);
        let started = Instant::now();
        assert_eq!(std::fs::metadata(path.join("file")).unwrap().len(), 3);
        store.seed("file", b"new generation");
        // The real kernel's cache cannot use a mocked Rust clock. Wait past its
        // remaining 1s, but well before the former restarted 4s TTL would expire.
        std::thread::sleep(Duration::from_millis(1100));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "fixture scheduling exceeded the TTL discrimination window"
        );
        assert_eq!(std::fs::metadata(path.join("file")).unwrap().len(), 14);
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn a_standard_readdir_does_not_hide_changes_past_the_original_attribute_ttl() {
    use std::os::unix::fs::MetadataExt;

    let store = MemoryStore::new();
    store.standard_listing.store(true, Ordering::Relaxed);
    store.seed("file", b"old");
    store
        .objects
        .lock()
        .unwrap()
        .get_mut("file")
        .unwrap()
        .metadata
        .insert("mode".into(), (libc::S_IFREG | 0o640).to_string());
    let mut config = MemoryStore::config(16);
    config.stat_cache_ttl = Duration::from_secs(4);
    let fs = Filesystem::new(config, store.clone()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let node = runtime.block_on(fs.lookup(1, "file")).unwrap();
    mounted(fs, |path| {
        node.state.lock().unwrap().fetched = Instant::now() - Duration::from_secs(3);
        let started = Instant::now();
        store
            .objects
            .lock()
            .unwrap()
            .get_mut("file")
            .unwrap()
            .metadata
            .insert("mode".into(), (libc::S_IFREG | 0o600).to_string());
        let names = std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(names, ["file"]);
        assert_eq!(
            std::fs::metadata(path.join("file")).unwrap().mode() & 0o7777,
            0o640
        );
        std::thread::sleep(Duration::from_millis(1100));
        assert!(started.elapsed() < Duration::from_secs(3));
        assert_eq!(
            std::fs::metadata(path.join("file")).unwrap().mode() & 0o7777,
            0o600
        );
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn exhausted_file_handles_reject_create_before_namespace_mutation() {
    let store = MemoryStore::new();
    store.seed("source", b"original bytes");
    let mut config = MemoryStore::config(16);
    config.entry_limit = 8;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    mounted(fs, |path| {
        let mut files = (0..8)
            .map(|_| std::fs::File::open(path.join("source")).unwrap())
            .collect::<Vec<_>>();
        let error = std::fs::File::create(path.join("new")).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
        assert!(
            !path.join("new").exists(),
            "handle admission must precede creating a dirty namespace entry"
        );
        files.pop();
        let mut created = std::fs::File::create(path.join("new")).unwrap();
        std::io::Write::write_all(&mut created, b"committed after release").unwrap();
        created.sync_all().unwrap();
    });
    assert_eq!(store.bytes("source"), b"original bytes");
    assert_eq!(store.bytes("new"), b"committed after release");
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn live_directory_handles_use_the_handle_budget_not_request_concurrency() {
    let store = MemoryStore::new();
    store.seed("file", b"independent bytes");
    let mut config = MemoryStore::config(16);
    config.max_requests = 2;
    config.entry_limit = 32;
    let fs = Filesystem::new(config, store).unwrap();
    mounted(fs.clone(), |path| {
        let mut held = (0..32)
            .map(|_| {
                std::fs::read_dir(path).expect("idle directory handles are not active requests")
            })
            .collect::<Vec<_>>();
        assert_eq!(
            std::fs::read_dir(path).unwrap_err().raw_os_error(),
            Some(libc::EMFILE)
        );
        assert_eq!(
            std::fs::File::open(path.join("file"))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EMFILE),
            "file and directory handles share the same bounded ownership budget"
        );
        let names = held[0]
            .by_ref()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(names, ["file"]);
        // Linux queues RELEASEDIR asynchronously. Verify actual handle retirement
        // before unmount can abort the outstanding batch or destroy the adapter.
        let root = fs.node(1).unwrap();
        assert_eq!(root.state.lock().unwrap().opens, held.len() as u64);
        drop(held);
        let deadline = Instant::now() + Duration::from_secs(2);
        while root.state.lock().unwrap().opens != 0 {
            assert!(Instant::now() < deadline, "directory handles still pinned");
            std::thread::yield_now();
        }
    });
    assert_eq!(fs.node(1).unwrap().state.lock().unwrap().opens, 0);
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_du_reclaims_kernel_cached_entries_without_losing_open_file_bytes() {
    use std::io::Read;

    let store = MemoryStore::new();
    for directory in 0..32 {
        for file in 0..16 {
            store.seed(&format!("dir-{directory:02}/file-{file:02}"), &[b'x'; 513]);
        }
    }
    store.seed("anchor", b"held throughout traversal");
    for entry_limit in [2048, 128] {
        let mut config = MemoryStore::config(16);
        config.entry_limit = entry_limit;
        config.stat_cache_ttl = Duration::from_secs(60);
        config.mount_options.push("ro".into());
        let fs = Filesystem::new(config, store.clone()).unwrap();
        mounted(fs.clone(), |path| {
            let mut anchor = std::fs::File::open(path.join("anchor")).unwrap();
            let output = std::process::Command::new("timeout")
                .args(["15s", "du", "-s", "--block-size=1"])
                .arg(path)
                .output()
                .unwrap();
            let namespace = fs.namespace.lock().unwrap();
            let kernel_pinned = namespace
                .nodes
                .values()
                .filter(|node| node.state.lock().unwrap().lookups != 0)
                .count();
            let entries = namespace.nodes.len();
            let evictions = namespace.evictions;
            drop(namespace);
            assert!(
                output.status.success(),
                "du must traverse more names than the inode bound: {output:?}; entries={}, kernel_pinned={kernel_pinned}",
                entries
            );
            eprintln!(
                "limit={entry_limit}, entries={}, kernel_pinned={kernel_pinned}, evictions={}, du={:?}",
                entries, evictions, output
            );
            assert!(entries <= entry_limit as usize);
            if entry_limit == 128 {
                assert!(evictions > 0);
            }
            assert!(output.stderr.is_empty(), "{output:?}");
            // 512 files each use two 512-byte blocks, plus one block for the anchor.
            assert_eq!(
                String::from_utf8(output.stdout)
                    .unwrap()
                    .split_whitespace()
                    .next(),
                Some("524800")
            );
            let mut bytes = Vec::new();
            anchor.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"held throughout traversal");
            assert_eq!(
                std::fs::read(path.join("dir-00/file-00")).unwrap(),
                [b'x'; 513]
            );
        });
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_pressure_prefixes_advance_exhausted_pages_without_false_eof() {
    use std::io::Read;

    let store = MemoryStore::new();
    for file in 0..1536 {
        store.seed(&format!("file-{file:04}"), &[b'x'; 513]);
    }
    for metadata_limit in [None, Some(16 << 20)] {
        let mut config = MemoryStore::config(16);
        config.entry_limit = 2048;
        config.metadata_limit = metadata_limit;
        config.stat_cache_ttl = Duration::from_secs(60);
        config.mount_options.push("ro".into());
        let fs = Filesystem::new(config, store.clone()).unwrap();
        mounted(fs.clone(), |path| {
            // Real open files maintain pressure across every reply. All names
            // fit the bound, isolating cursor progress from capacity exhaustion.
            let mut held = (0..1024)
                .map(|file| std::fs::File::open(path.join(format!("file-{file:04}"))).unwrap())
                .collect::<Vec<_>>();
            let output = std::process::Command::new("timeout")
                .args(["15s", "du", "-s", "--block-size=1"])
                .arg(path)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            // 1536 independent object bodies each occupy two 512-byte blocks.
            assert_eq!(
                String::from_utf8(output.stdout)
                    .unwrap()
                    .split_whitespace()
                    .next(),
                Some("1572864")
            );
            let namespace = fs.namespace.lock().unwrap();
            assert!(namespace.nodes.len() <= 2048);
            assert_eq!(namespace.capacity_failures, 0);
            drop(namespace);
            let mut bytes = Vec::new();
            held[0].read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, [b'x'; 513]);
        });
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_flat_directory_retires_kernel_owners_before_the_next_backend_page() {
    let store = MemoryStore::new();
    // More names than the namespace budget, with no external inode owners.
    // Pending PLUS entries need headroom before their lookups reach the kernel.
    for file in 0..8192 {
        store.seed(&format!("file-{file:04}"), &[b'x'; 513]);
    }
    for metadata_limit in [None, Some(16 << 20)] {
        let mut config = MemoryStore::config(16);
        config.entry_limit = 2048;
        config.metadata_limit = metadata_limit;
        config.stat_cache_ttl = Duration::from_secs(60);
        config.mount_options.push("ro".into());
        let fs = Filesystem::new(config, store.clone()).unwrap();
        mounted(fs.clone(), |path| {
            let output = std::process::Command::new("timeout")
                .args(["15s", "du", "-s", "--block-size=1"])
                .arg(path)
                .output()
                .unwrap();
            let namespace = fs.namespace.lock().unwrap();
            eprintln!(
                "flat: metadata={:?}, entries={}, kernel_pinned={}, evictions={}, capacity_failures={}, output={output:?}",
                fs.metadata_usage(),
                namespace.nodes.len(),
                namespace
                    .nodes
                    .values()
                    .filter(|node| node.state.lock().unwrap().lookups != 0)
                    .count(),
                namespace.evictions,
                namespace.capacity_failures
            );
            let failures = namespace.capacity_failures;
            drop(namespace);
            assert!(output.status.success(), "{output:?}");
            assert_eq!(failures, 0);
            assert!(output.stderr.is_empty(), "{output:?}");
            assert_eq!(
                String::from_utf8(output.stdout)
                    .unwrap()
                    .split_whitespace()
                    .next(),
                Some("8388608")
            );
            assert!(fs.namespace.lock().unwrap().nodes.len() <= 2048);
            assert_eq!(std::fs::read(path.join("file-0000")).unwrap(), [b'x'; 513]);
        });
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn namespace_pressure_does_not_reclaim_or_reference_unsent_plus_entries() {
    let store = MemoryStore::new();
    for number in 0..12 {
        store.seed(&format!("{number:04}"), b"data");
    }
    let mut config = MemoryStore::config(16);
    config.entry_limit = 8;
    let fs = Filesystem::new(config, store).unwrap();
    mounted(fs.clone(), |path| {
        let error = std::fs::read_dir(path)
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOMEM));
        let namespace = fs.namespace.lock().unwrap();
        assert!(namespace.nodes.len() <= 8);
        assert!(
            namespace
                .nodes
                .values()
                .filter(|node| node.ino != 1)
                .all(|node| node.state.lock().unwrap().lookups == 0),
            "an unsent buffer must neither acquire references nor evade the inode bound"
        );
    });
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn plus_common_prefixes_preserve_directory_marker_permissions_and_ownership() {
    use std::os::unix::fs::MetadataExt;

    let store = MemoryStore::new();
    store.seed("directory/", b"");
    store.seed("directory/child", b"data");
    store
        .objects
        .lock()
        .unwrap()
        .get_mut("directory/")
        .unwrap()
        .metadata
        .extend([
            ("mode".into(), (libc::S_IFDIR | 0o750).to_string()),
            ("uid".into(), "1234".into()),
            ("gid".into(), "5678".into()),
        ]);
    for page_size in [1000, 1] {
        store.page_size.store(page_size, Ordering::Relaxed);
        store.head_keys.lock().unwrap().clear();
        let fs = store.filesystem(16);
        mounted(fs, |path| {
            let names = std::fs::read_dir(path)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>();
            assert_eq!(names, ["directory"]);
            let metadata = std::fs::metadata(path.join("directory")).unwrap();
            assert_eq!(metadata.mode() & 0o7777, 0o750);
            assert_eq!((metadata.uid(), metadata.gid()), (1234, 5678));
        });
        let heads = store.head_keys.lock().unwrap();
        let marker_heads = heads
            .iter()
            .filter(|key| key.starts_with("directory"))
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            marker_heads,
            if page_size == 1 {
                vec!["directory/"]
            } else {
                vec![]
            },
            "a complete flat page reuses marker metadata; a common prefix resolves it"
        );
    }
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn unsupported_hardlink_emulation_fails_before_creating_an_alias() {
    let store = MemoryStore::new();
    store.seed("source", b"original bytes");
    let mut config = MemoryStore::config(16);
    config.emulate_hardlinks_as_symlinks = true;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    mounted(fs, |path| {
        let error = std::fs::hard_link(path.join("source"), path.join("alias")).unwrap_err();
        assert_eq!(
            std::fs::symlink_metadata(path.join("alias"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound,
            "a rejected Linux LINK must not leave a symlink behind"
        );
        assert_eq!(error.raw_os_error(), Some(libc::EOPNOTSUPP));
        assert_eq!(
            std::fs::read(path.join("source")).unwrap(),
            b"original bytes"
        );
    });
    assert!(!store.objects.lock().unwrap().contains_key("alias"));
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_writer_metadata_xattrs_links_and_removal_preserve_committed_bytes() {
    use rustix::fs::{FallocateFlags, Mode, XattrFlags};
    use std::{
        io::{Read, Seek, SeekFrom, Write},
        os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
        time::UNIX_EPOCH,
    };

    let store = MemoryStore::new();
    let mut config = MemoryStore::config(16);
    config.enable_specials = true;
    config.fsync_on_close = true;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    mounted(fs, |path| {
        let directory = path.join("directory");
        std::fs::create_dir(&directory).unwrap();
        let source = directory.join("file");
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&source)
            .unwrap();
        file.write_all(b"independent full-byte proof").unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            store.bytes("directory/file"),
            b"independent full-byte proof"
        );
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o640)).unwrap();
        std::os::unix::fs::chown(&source, Some(1234), Some(5678)).unwrap();
        let modified = UNIX_EPOCH + Duration::from_secs(1_700_000_123);
        file.set_modified(modified).unwrap();
        let metadata = file.metadata().unwrap();
        assert_eq!(metadata.mode() & 0o7777, 0o640);
        assert_eq!((metadata.uid(), metadata.gid()), (1234, 5678));
        assert_eq!(metadata.modified().unwrap(), modified);

        let attribute = [0, 255, 83];
        rustix::fs::setxattr(&source, "user.fixture", &attribute, XattrFlags::CREATE).unwrap();
        assert_eq!(
            rustix::fs::setxattr(&source, "user.fixture", b"other", XattrFlags::CREATE),
            Err(rustix::io::Errno::EXIST)
        );
        let mut short = [0_u8; 2];
        assert_eq!(
            rustix::fs::getxattr(&source, "user.fixture", &mut short[..]),
            Err(rustix::io::Errno::RANGE)
        );
        let mut value = [0_u8; 16];
        let length = rustix::fs::getxattr(&source, "user.fixture", &mut value[..]).unwrap();
        assert_eq!(&value[..length], &attribute);
        let mut names = [0_u8; 1024];
        let length = rustix::fs::listxattr(&source, &mut names[..]).unwrap();
        assert!(
            names[..length]
                .split(|&byte| byte == 0)
                .any(|name| name == b"user.fixture")
        );
        rustix::fs::removexattr(&source, "user.fixture").unwrap();
        assert_eq!(
            rustix::fs::getxattr(&source, "user.fixture", &mut value[..]),
            Err(rustix::io::Errno::NODATA)
        );

        rustix::fs::fallocate(&file, FallocateFlags::empty(), 0, 8192).unwrap();
        file.set_len(4096).unwrap();
        rustix::fs::fallocate(&file, FallocateFlags::KEEP_SIZE, 8192, 4096).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 4096);
        assert_eq!(
            rustix::fs::fallocate(
                &file,
                FallocateFlags::KEEP_SIZE | FallocateFlags::PUNCH_HOLE,
                0,
                4096
            ),
            Err(rustix::io::Errno::OPNOTSUPP)
        );
        let mut expected = b"independent full-byte proof".to_vec();
        expected.resize(4096, 0);
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut read = Vec::new();
        file.read_to_end(&mut read).unwrap();
        assert_eq!(read, expected);
        file.sync_all().unwrap();
        assert_eq!(store.bytes("directory/file"), expected);
        drop(file);

        let moved = directory.join("moved");
        std::fs::rename(&source, &moved).unwrap();
        let link = directory.join("link");
        std::os::unix::fs::symlink("moved", &link).unwrap();
        assert_eq!(std::fs::symlink_metadata(&link).unwrap().len(), 0);
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("moved"));
        assert_eq!(std::fs::read(&link).unwrap(), expected);
        let fifo = directory.join("fifo");
        rustix::fs::mkfifoat(rustix::fs::CWD, &fifo, Mode::from_bits_truncate(0o600)).unwrap();
        assert!(
            std::fs::symlink_metadata(&fifo)
                .unwrap()
                .file_type()
                .is_fifo()
        );
        std::fs::File::open(&directory).unwrap().sync_all().unwrap();
        assert_eq!(store.bytes("directory/moved"), expected);
        assert_eq!(
            std::fs::remove_dir(&directory).unwrap_err().kind(),
            std::io::ErrorKind::DirectoryNotEmpty
        );
        std::fs::remove_file(&link).unwrap();
        std::fs::remove_file(&fifo).unwrap();
        std::fs::remove_file(&moved).unwrap();
        std::fs::remove_dir(&directory).unwrap();
    });
    assert!(store.objects.lock().unwrap().is_empty());
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn native_symlink_sizes_match_object_bodies_and_preserve_readlink() {
    let store = MemoryStore::new();
    for (name, body) in [("empty", b"".as_slice()), ("body", b"retained".as_slice())] {
        store.seed(name, body);
        store
            .objects
            .lock()
            .unwrap()
            .get_mut(name)
            .unwrap()
            .metadata
            .insert("--symlink-target".into(), "missing-target".into());
    }
    mounted(store.filesystem(16), |path| {
        for (name, expected) in [("empty", 0), ("body", 8)] {
            let link = path.join(name);
            assert_eq!(std::fs::symlink_metadata(&link).unwrap().len(), expected);
            assert_eq!(
                std::fs::read_link(&link).unwrap(),
                Path::new("missing-target")
            );
        }
        let link = path.join("created");
        std::os::unix::fs::symlink("empty", &link).unwrap();
        assert_eq!(std::fs::symlink_metadata(&link).unwrap().len(), 0);
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("empty"));
        std::fs::File::open(path).unwrap().sync_all().unwrap();
    });
    mounted(store.filesystem(16), |path| {
        let link = path.join("created");
        assert_eq!(std::fs::symlink_metadata(&link).unwrap().len(), 0);
        assert_eq!(std::fs::read_link(&link).unwrap(), Path::new("empty"));
    });
    assert_eq!(store.bytes("created"), b"");
    assert_eq!(store.bytes("body"), b"retained");
}

#[test]
#[ignore = "requires an explicitly authorized Linux FUSE fixture"]
fn fsync_on_close_commits_dirty_bytes_before_the_mount_is_destroyed() {
    let store = MemoryStore::new();
    let mut config = MemoryStore::config(16);
    config.fsync_on_close = true;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    mounted(fs, |path| {
        std::fs::write(path.join("file"), b"durable close boundary").unwrap();
        assert_eq!(store.bytes("file"), b"durable close boundary");
    });
}
