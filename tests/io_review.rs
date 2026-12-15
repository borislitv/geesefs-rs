#![forbid(unsafe_code)]
mod support;
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig},
};
use futures_util::FutureExt;
use geesefs_rs::{
    backend::s3::{ObjectHead, S3},
    budget::Budget,
    config::ListType,
    disk_cache::{PreparedDiskCache, State},
    error::Error,
    filesystem::Filesystem,
};
use std::{
    os::unix::fs::PermissionsExt,
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};
use support::MemoryStore;
use tiny_http::{Header, Response, Server};
use tokio::time::timeout;
const MIB: usize = 1024 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test]
async fn uninstrumented_library_client_does_not_advertise_zero_heap() {
    let fs = MemoryStore::new().filesystem(32);
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("geesefs_system_requested_bytes"));
    assert!(geesefs_rs::metrics::allocation_stats()["allocated_bytes"].is_null());
}

#[tokio::test]
async fn sdk_ext_v1_listing_keeps_the_directory() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let mut config = MemoryStore::config(64);
    config.endpoint = format!("http://{}", server.server_addr());
    config.list_type = Some(ListType::Extended);
    config.negative_lookup_cache_size = 64;
    let s = client(&server).with_options(&config).unwrap();
    let fs = Filesystem::new(config, Arc::new(s)).unwrap();
    let task = std::thread::spawn(move || {
        let contents = |name: &str| {
            format!(
                "<Contents><Key>prefix/{name}</Key><Size>1</Size><ETag>&quot;v&quot;</ETag></Contents>"
            )
        };
        let mut first = (0..999)
            .map(|i| contents(&format!("a{i:04}")))
            .collect::<String>();
        first.push_str(&contents("pkg.rpm"));
        for i in 0..4 {
            let q = server.recv_timeout(DEADLINE).unwrap().unwrap();
            let url = reqwest::Url::parse(&format!("http://localhost{}", q.url())).unwrap();
            let pairs = url
                .query_pairs()
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(pairs["list-type"], "ext-v1");
            assert_eq!(pairs["prefix"], "prefix/");
            let token = pairs.contains_key("continuation-token");
            let after = pairs.get("start-after").map(|v| v.as_ref());
            let xml = if i < 2 {
                assert_eq!(pairs.contains_key("delimiter"), i == 1);
                format!(
                    "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>cursor</NextContinuationToken>{first}</ListBucketResult>"
                )
            } else {
                assert!(token || matches!(after, Some("prefix/pkg.rpm" | "prefix/pkg")));
                let extra = if after == Some("prefix/pkg") {
                    contents("pkg.rpm")
                } else {
                    String::new()
                };
                format!(
                    "<ListBucketResult><IsTruncated>false</IsTruncated>{extra}<CommonPrefixes><Prefix>prefix/pkg/</Prefix></CommonPrefixes></ListBucketResult>"
                )
            };
            let done = i >= 2 && !token;
            q.respond(Response::from_string(xml)).unwrap();
            if done {
                break;
            }
        }
    });
    let first = fs.directory_remainder(1, "", "", 1000).await.unwrap();
    let last = first.next_after.unwrap();
    let next = fs
        .directory_remainder(1, last.as_str(), last.as_str(), 1000)
        .await
        .unwrap();
    task.join().unwrap();
    let names = first
        .entries
        .iter()
        .chain(&next.entries)
        .map(|e| e.name.as_str())
        .collect::<Vec<_>>();
    assert!(names.contains(&"pkg"));
    assert_eq!(names.len(), 1001);
    assert_eq!(&names[999..], &["pkg", "pkg.rpm"]);
}

#[tokio::test]
async fn flush_failure_cannot_starve_independent_inodes() {
    let store = MemoryStore::new();
    store.seed("a", b"aaaa");
    store.seed("b", b"bbbb");
    let fs = store.filesystem(32);
    let a = fs.lookup(1, "a").await.unwrap();
    let b = fs.lookup(1, "b").await.unwrap();
    fs.write(a.ino, 0, b"AAAA").await.unwrap();
    fs.write(b.ino, 0, b"BBBB").await.unwrap();
    store.fail_put.store(true, Ordering::SeqCst);
    assert!(fs.fsync(a.ino).await.is_err());
    store.fail_put.store(false, Ordering::SeqCst);
    store.seed("a", b"a_v2");
    for _ in 0..3 {
        assert!(matches!(fs.flush_all().await, Err(Error::Fs(libc::ESTALE))));
    }
    assert_eq!(store.bytes("b"), b"BBBB");
    assert_eq!(store.bytes("a"), b"a_v2");
    assert_eq!(fs.read(a.ino, 0, 4).await.unwrap().as_slice(), b"AAAA");
}

#[tokio::test]
async fn cold_miss_is_shared_only_by_current_waiters() {
    let store = MemoryStore::new();
    let fs = store.filesystem(32);
    let (seen, release) = store.pause_head();
    let mut first = Box::pin(fs.lookup(1, "late"));
    assert!(first.as_mut().now_or_never().is_none());
    seen.await.unwrap();
    let mut second = Box::pin(fs.lookup(1, "late"));
    assert!(second.as_mut().now_or_never().is_none());
    release.send(()).unwrap();
    assert!(matches!(first.await, Err(Error::Fs(libc::ENOENT))));
    assert!(matches!(second.await, Err(Error::Fs(libc::ENOENT))));
    assert_eq!(*store.head_keys.lock().unwrap(), ["late", "late/"]);
    assert_eq!(store.list_calls.load(Ordering::Relaxed), 1);
    store.seed("late", b"new");
    assert_eq!(fs.lookup(1, "late").await.unwrap().attr().size, 3);
}

#[tokio::test]
async fn rename_checks_nonempty_destination_without_waiting_for_child_metadata() {
    let store = MemoryStore::new();
    store.standard_listing.store(true, Ordering::Relaxed);
    for key in ["src/", "dst/", "dst/child"] {
        store.seed(key, b"");
    }
    let fs = store.filesystem(32);
    let dst = fs.lookup(1, "dst").await.unwrap();
    let (seen, release) = store.pause_head();
    let mut child = Box::pin(fs.lookup(dst.ino, "child"));
    assert!(child.as_mut().now_or_never().is_none());
    seen.await.unwrap();
    let result = timeout(Duration::from_secs(1), fs.rename(1, "src", 1, "dst")).await;
    release.send(()).unwrap();
    child.await.unwrap();
    assert!(matches!(result, Ok(Err(Error::Fs(libc::ENOTEMPTY)))));
    assert_eq!(store.copy_calls.load(Ordering::Relaxed), 0);
    assert_eq!(store.delete_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn common_prefix_does_not_renew_expired_permissions_when_a_marker_appears() {
    for lookahead in [false, true] {
        let store = MemoryStore::new();
        store.page_size.store(1, Ordering::Relaxed);
        store.seed("pkg/child", b"child");
        let fs = store.filesystem(32);
        let dir = fs.lookup(1, "pkg").await.unwrap();
        assert_eq!(dir.attr().perm, 0o755);
        dir.state.lock().unwrap().fetched -= fs.config.stat_cache_ttl;
        store.seed("pkg/", b"");
        store
            .objects
            .lock()
            .unwrap()
            .get_mut("pkg/")
            .unwrap()
            .metadata
            .insert("mode".into(), "448".into());
        if lookahead {
            store.seed("pkg-0", b"a");
            store.seed("pkg-1", b"b");
        }
        let page = fs.directory_chunk(1, "", 1).await.unwrap();
        assert_eq!(page[0].name, "pkg");
        assert_eq!(
            fs.refresh_inode_if_expired(dir.ino)
                .await
                .unwrap()
                .attr()
                .perm,
            0o700
        );
        assert_eq!(fs.lookup(1, "pkg").await.unwrap().attr().perm, 0o700);
    }
}

#[tokio::test]
async fn sdk_listing_never_probes_dot_components_for_ordinary_names() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let mut config = MemoryStore::config(32);
    config.list_type = Some(ListType::Extended);
    config.stat_cache_ttl = Duration::ZERO;
    let s = client(&server).with_options(&config).unwrap();
    let fs = Filesystem::new(config, Arc::new(s)).unwrap();
    let task = std::thread::spawn(move || {
        for (after, token, index) in [
            ("", "", 0),
            ("", "opaque1", 1),
            ("", "", 3),
            ("..-a-0", "", 1),
            ("..-a-1", "", 2),
            ("..-a-2", "", 3),
        ] {
            let request = server.recv_timeout(DEADLINE).unwrap().unwrap();
            let url = reqwest::Url::parse(&format!("http://localhost{}", request.url())).unwrap();
            let query = url
                .query_pairs()
                .collect::<std::collections::BTreeMap<_, _>>();
            let probe = index == 3 && after.is_empty();
            assert_eq!(
                query["prefix"],
                if probe { "prefix/..-a/" } else { "prefix/" }
            );
            assert_eq!(
                query.get("continuation-token").map_or("", |s| s.as_ref()),
                token
            );
            assert_eq!(query.contains_key("start-after"), !after.is_empty());
            if !after.is_empty() {
                assert_eq!(query["start-after"], format!("prefix/{after}"));
            }
            let mut xml = format!("<ListBucketResult><IsTruncated>{}</IsTruncated>", index < 2);
            if index < 2 {
                xml.push_str(&format!(
                    "<NextContinuationToken>opaque{}</NextContinuationToken>",
                    index + 1
                ));
            }
            if index < 3 {
                xml.push_str(&format!("<Contents><Key>prefix/..-a-{index}</Key><Size>1</Size><ETag>v</ETag></Contents>"));
            }
            request
                .respond(Response::from_string(xml + "</ListBucketResult>"))
                .unwrap();
        }
    });
    let mut after = String::new();
    for i in 0..3 {
        let page = fs.directory_chunk(1, &after, 1).await.unwrap();
        after = page[0].name.to_string();
        assert_eq!(after, format!("..-a-{i}"));
    }
    assert!(fs.directory_chunk(1, &after, 1).await.unwrap().is_empty());
    task.join().unwrap();
}

#[tokio::test]
async fn denied_subtree_probe_resumes_the_authorized_parent_cursor() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let mut config = MemoryStore::config(32);
    config.list_type = Some(ListType::Extended);
    config.stat_cache_ttl = Duration::ZERO;
    let s = client(&server).with_options(&config).unwrap();
    let fs = Filesystem::new(config, Arc::new(s)).unwrap();
    let task = std::thread::spawn(move || {
        for (index, token) in ["", "first", "", "second"].into_iter().enumerate() {
            let request = server.recv_timeout(DEADLINE).unwrap().unwrap();
            let url = reqwest::Url::parse(&format!("http://localhost{}", request.url())).unwrap();
            let query = url
                .query_pairs()
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(
                query.get("continuation-token").map_or("", |s| s.as_ref()),
                token
            );
            if index == 2 {
                assert_eq!(query["prefix"], "prefix/pkg/");
                request
                    .respond(
                        Response::from_string("<Error><Code>AccessDenied</Code></Error>")
                            .with_status_code(403),
                    )
                    .unwrap();
                continue;
            }
            assert_eq!(query["prefix"], "prefix/");
            let page = if index < 2 {
                let next = ["first", "second"][index];
                format!(
                    "<IsTruncated>true</IsTruncated><NextContinuationToken>{next}</NextContinuationToken><Contents><Key>prefix/pkg-{index}</Key><Size>1</Size><ETag>v</ETag></Contents>"
                )
            } else {
                "<IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>prefix/pkg/</Prefix></CommonPrefixes>".into()
            };
            request
                .respond(Response::from_string(format!(
                    "<ListBucketResult>{page}</ListBucketResult>"
                )))
                .unwrap();
        }
    });
    let first = fs.directory_chunk(1, "", 1).await.unwrap();
    assert_eq!(first[0].name, "pkg");
    task.join().unwrap();
}

#[tokio::test]
async fn same_cold_key_lookups_should_agree() {
    let store = MemoryStore::new();
    store.page_size.store(1, Ordering::SeqCst);
    store.seed("a", b"aaaa");
    store.seed("z", b"zzzz");
    let mut config = MemoryStore::config(32);
    config.list_type = Some(ListType::Extended);
    let fs = Filesystem::new(config, store.clone()).unwrap();
    let (observed, release) = store.pause_head_response();
    let a = tokio::spawn({
        let fs = fs.clone();
        async move { fs.lookup(1, "z").await }
    });
    timeout(DEADLINE, observed).await.unwrap().unwrap();
    let mut second = Box::pin(fs.lookup(1, "z"));
    assert!(second.as_mut().now_or_never().is_none());
    release.send(()).unwrap();
    let b = timeout(DEADLINE, second).await.unwrap().unwrap();
    assert_eq!(a.await.unwrap().unwrap().ino, b.ino);
    assert_eq!(*store.head_keys.lock().unwrap(), ["z"]);
}

#[tokio::test]
async fn cancelled_cold_lookup_releases_waiters_without_blocking_other_names() {
    let store = MemoryStore::new();
    store.seed("z", b"ok");
    store.seed("unrelated", b"other");
    let fs = store.filesystem(32);
    let (observed, _hold) = store.pause_head_response();
    let owner = tokio::spawn({
        let fs = fs.clone();
        async move { fs.lookup(1, "z").await }
    });
    timeout(DEADLINE, observed).await.unwrap().unwrap();
    let mut second = Box::pin(fs.lookup(1, "z"));
    assert!(second.as_mut().now_or_never().is_none());
    let other = timeout(DEADLINE, fs.lookup(1, "unrelated"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other.attr().size, 5);
    owner.abort();
    assert!(owner.await.is_err());
    assert_eq!(
        timeout(DEADLINE, second)
            .await
            .unwrap()
            .unwrap()
            .attr()
            .size,
        2
    );
    assert_eq!(*store.head_keys.lock().unwrap(), ["z", "unrelated", "z"]);
}

#[test]
fn read_only_mount_reclaims_write_ingress_without_raising_total_or_changing_flush() {
    let m = MemoryStore::new();
    *m.cache_namespace.lock().unwrap() = Some([41; 32]);
    let dir = tempfile::tempdir().unwrap();
    let mp = tempfile::tempdir().unwrap();
    let mut config = MemoryStore::config(32768);
    config.mount_options = vec!["ro".into()];
    config.mountpoint = mp.path().into();
    config.disk_cache_dir = Some(dir.path().into());
    config.disk_cache_max_size = Some(10_000_000_000_000);
    config.disk_cache_regex = Some(".*".parse().unwrap());
    let fs = Filesystem::new(config, m).unwrap();
    let rw = MemoryStore::new().filesystem(32768).effective_budgets();
    let b = fs.effective_budgets();
    assert_eq!(b.ingress_bytes, 0);
    assert_eq!(b.payload_limit_bytes, rw.payload_limit_bytes);
    assert_eq!(b.flush_bytes, rw.flush_bytes);
    assert_eq!(b.data_shared_bytes, rw.data_shared_bytes + rw.ingress_bytes);
    assert!(b.data_shared_bytes - b.disk_cache_funding_bytes > 4 * 1024 * MIB);
}

#[tokio::test]
async fn no_lost_directory_at_s3_page_boundary() {
    let store = MemoryStore::new();
    for i in 0..999 {
        store.seed(&format!("a{i:04}"), b"x");
    }
    store.seed("pkg.rpm", b"p");
    store.seed("pkg/child", b"c");
    let mut config = MemoryStore::config(64);
    config.list_type = Some(ListType::Extended);
    config.negative_lookup_cache_size = 64;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    let mut cursor = String::new();
    let mut names = vec![];
    for _ in 0..4 {
        let next = fs
            .directory_remainder(1, &cursor, &cursor, 1000)
            .await
            .unwrap();
        let Some(after) = next.next_after else { break };
        for e in next.entries {
            names.push(e.name.as_str().to_owned());
        }
        cursor = after.as_str().to_owned();
    }
    let direct = fs.lookup(1, "pkg").await.unwrap();
    assert_eq!(direct.attr().kind, fuser::FileType::Directory);
    assert_eq!(names.len(), 1001);
    assert_eq!(&names[999..], &["pkg", "pkg.rpm"]);
}

#[tokio::test]
async fn directory_boundaries_preserve_nested_prefixes_across_multiple_wire_pages() {
    for (wire, limit) in [(1, 1), (2, 1), (2, 3), (3, 2), (5, 5)] {
        let store = MemoryStore::new();
        store.page_size.store(wire, Ordering::SeqCst);
        for key in [
            "é/one", "é!", "é-.a", "é-.b", "é-/two", "é-0", "é.rpm", "é1", "z",
        ] {
            store.seed(key, b"x");
        }
        let fs = store.filesystem(32);
        let mut after = String::new();
        let mut names = Vec::new();
        for _ in 0..12 {
            let page = fs.directory_chunk(1, &after, limit).await.unwrap();
            if page.is_empty() {
                break;
            }
            for entry in page {
                after = entry.name.to_string();
                names.push(after.clone());
            }
        }
        assert_eq!(
            names,
            ["z", "é", "é!", "é-", "é-.a", "é-.b", "é-0", "é.rpm", "é1"]
        );
    }
}

#[tokio::test]
async fn long_punctuation_run_has_bounded_lookahead_and_stable_seek() {
    for directory in [false, true] {
        let store = MemoryStore::new();
        store.page_size.store(2, Ordering::SeqCst);
        for i in 0..64 {
            store.seed(&format!("pkg-{i:03}"), b"package");
        }
        if directory {
            store.seed("pkg/child", b"child");
        }
        let mut config = MemoryStore::config(32);
        config.stat_cache_ttl = Duration::ZERO;
        let fs = Filesystem::new(config, store.clone()).unwrap();
        for _ in 0..2 {
            let before = store.list_calls.load(Ordering::Relaxed);
            let page = fs.directory_chunk(1, "", 1).await.unwrap();
            assert_eq!(page[0].name, if directory { "pkg" } else { "pkg-000" });
            assert!(store.list_calls.load(Ordering::Relaxed) - before <= 3);
        }
        assert_eq!(
            fs.directory_chunk(1, "pkg-062", 1).await.unwrap()[0].name,
            "pkg-063"
        );
    }
}

#[tokio::test]
async fn rmdir_stops_after_the_first_visible_child_without_sorting() {
    let store = MemoryStore::new();
    store.page_size.store(1, Ordering::Relaxed);
    store.seed("dir/", b"");
    for i in 0..4 {
        store.seed(&format!("dir/pkg-{i}"), b"content");
    }
    *store.failed_list_prefix.lock().unwrap() = Some("dir/pkg/".into());
    let fs = store.filesystem(32);
    assert!(matches!(
        fs.unlink(1, "dir", true).await,
        Err(Error::Fs(libc::ENOTEMPTY))
    ));
    // The marker occupies the entire first page. Stop on the next one.
    assert_eq!(store.list_calls.load(Ordering::Relaxed), 2);
    assert_eq!(store.delete_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn stale_negative_must_not_erase_newer_positive() {
    let store = MemoryStore::new();
    store.seed("pkg.rpm", b"bytes");
    let mut config = MemoryStore::config(64);
    config.list_type = Some(ListType::Extended);
    config.negative_lookup_cache_size = 64;
    config.stat_cache_ttl = Duration::ZERO;
    let fs = Filesystem::new(config, store.clone()).unwrap();
    let original = fs.lookup(1, "pkg.rpm").await.unwrap();
    let mut old = store.objects.lock().unwrap().remove("pkg.rpm").unwrap();
    let (observed, release) = store.pause_list();
    let a = tokio::spawn({
        let fs = fs.clone();
        async move { fs.lookup(1, "pkg.rpm").await }
    });
    timeout(DEADLINE, observed).await.unwrap().unwrap();
    old.metadata.insert("mtime".into(), "1700001234".into());
    store.objects.lock().unwrap().insert("pkg.rpm".into(), old);
    let newer = fs.lookup(1, "pkg.rpm").await.unwrap();
    assert_eq!(original.ino, newer.ino);
    assert_eq!(
        newer.attr().mtime,
        SystemTime::UNIX_EPOCH + Duration::from_secs(1700001234)
    );
    release.send(()).unwrap();
    assert!(matches!(a.await.unwrap(), Err(Error::Fs(libc::EAGAIN))));
    assert_eq!(fs.read(newer.ino, 0, 5).await.unwrap().as_slice(), b"bytes");
    assert_eq!(fs.lookup(1, "pkg.rpm").await.unwrap().ino, newer.ino);
}

#[tokio::test]
async fn unrelated_required_read_must_not_wait_for_speculative_tail() {
    let store = MemoryStore::new();
    store.seed("pkg.rpm", &vec![7; 12 * MIB]);
    let mut config = MemoryStore::config(64);
    config.read_ahead = 5 * 1024;
    config.read_ahead_parallel = 5 * 1024;
    let (fs, _dir) = store.disk_filesystem(config).await;
    let ino = fs.lookup(1, "pkg.rpm").await.unwrap().ino;
    let a = fs.open_file(ino, false).unwrap();
    let b = fs.open_file(ino, false).unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    store
        .read_range_gates
        .lock()
        .unwrap()
        .insert((4 * MIB as u64, 5 * MIB), gate.clone());
    let first = tokio::spawn(async move { a.read(4 * MIB as u64, 4096).await });
    timeout(DEADLINE, store.read_started.notified())
        .await
        .unwrap();
    assert_eq!(
        *store.read_ranges.lock().unwrap(),
        [(4 * MIB as u64, 5 * MIB)]
    );
    // Finish the control before checking exact speculative coverage. Its
    // blocking L2 qualification may otherwise hold the inode lock and cause
    // the second reader to correctly fall back to required-only admission.
    let control = fs.open_file(ino, false).unwrap();
    let independently = timeout(Duration::from_secs(1), control.read(10 * MIB as u64, 4096))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(independently.as_slice(), &[7; 4096]);
    let mut second = tokio::spawn(async move { b.read(0, 4096).await });
    let ready = timeout(DEADLINE, &mut second).await;
    let blocked = ready.is_err();
    assert!(!first.is_finished());
    let ranges = store.read_ranges.lock().unwrap().clone();
    assert!(ranges.contains(&(0, 4 * MIB)), "{ranges:?}");
    gate.add_permits(1);
    first.await.unwrap().unwrap();
    let second = match ready {
        Ok(done) => done,
        Err(_) => second.await,
    };
    assert_eq!(second.unwrap().unwrap().as_slice(), &[7; 4096]);
    fs.shutdown().await.unwrap();
    assert!(!blocked);
}

#[test]
fn recovering_tier_does_not_consume_a_discarded_tail() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mount = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let store = MemoryStore::new();
        *store.cache_namespace.lock().unwrap() = Some([41; 32]);
        store.seed("pkg.rpm", &vec![3; 12 * MIB]);
        let mut config = MemoryStore::config(64);
        config.mountpoint = mount.path().into();
        config.disk_cache_dir = Some(dir.path().into());
        config.disk_cache_max_size = Some(16 * MIB as u64);
        config.disk_cache_regex = Some(".*".parse().unwrap());
        let fs = Filesystem::new(config, store.clone()).unwrap();
        fs.attach_disk_cache(PreparedDiskCache::prepare(dir.path(), 16 * MIB as u64).unwrap())
            .await
            .unwrap();
        let ino = fs.lookup(1, "pkg.rpm").await.unwrap().ino;
        let (entered, seen) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            wait.recv_timeout(DEADLINE).unwrap();
        });
        seen.await.unwrap();
        let (left, right) = (
            fs.open_file(ino, false).unwrap(),
            fs.open_file(ino, false).unwrap(),
        );
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *store.read_gate.lock().unwrap() = Some(gate.clone());
        let leader = tokio::spawn(async move { left.read(0, 131072).await });
        timeout(DEADLINE, store.read_started.notified())
            .await
            .unwrap();
        let start = 5 * MIB as u64 - 4096;
        let mut overlap = Box::pin(right.read(start, 8192));
        assert!(overlap.as_mut().now_or_never().is_none());
        *store.read_gate.lock().unwrap() = None;
        gate.add_permits(1);
        assert_eq!(leader.await.unwrap().unwrap().as_slice(), &[3; 131072]);
        assert_eq!(overlap.await.unwrap().as_slice(), &[3; 8192]);
        let retries = store.read_ranges.lock().unwrap().clone();
        assert_eq!(fs.disk_cache_state(), Some(State::Recovering));
        store.read_ranges.lock().unwrap().clear();
        let mut replied = false;
        let handle = fs.open_file(ino, false).unwrap();
        let late = handle
            .read_reply_data(6 * MIB as u64, 131072, |reply| {
                assert_eq!(reply.unwrap(), &[3; 131072]);
                replied = true;
            })
            .await;
        assert!(late.is_none());
        assert_eq!(fs.disk_cache_state(), Some(State::Recovering));
        let ranges = store.read_ranges.lock().unwrap().clone();
        assert!(replied);
        release.send(()).unwrap();
        blocker.await.unwrap();
        fs.shutdown().await.unwrap();
        assert_eq!(retries, [(0, 5 * MIB), (start, 8192)]);
        assert_eq!(ranges, [(6 * MIB as u64, 131072)]);
    });
}

fn client(server: &Server) -> S3 {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("fixture", "fixture", None, None, "test"))
        .endpoint_url(format!("http://{}", server.server_addr()))
        .force_path_style(true)
        .retry_config(RetryConfig::standard().with_max_attempts(1))
        .build();
    S3::new(Client::from_conf(config), "bucket".into(), "prefix".into()).unwrap()
}

#[tokio::test]
async fn sdk_unlink_keeps_the_etag_across_an_ambiguous_retry() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let config = MemoryStore::config(32);
    let fs = Filesystem::new(config, Arc::new(client(&server))).unwrap();
    let task = std::thread::spawn(move || {
        for i in 0..4 {
            let request = server.recv_timeout(DEADLINE).unwrap().unwrap();
            assert!(request.url().contains("/bucket/prefix/file"));
            match i {
                0 | 2 => {
                    assert_eq!(request.method(), &tiny_http::Method::Head);
                    request
                        .respond(
                            Response::from_string("abc")
                                .with_header(Header::from_bytes("ETag", "\"old\"").unwrap()),
                        )
                        .unwrap();
                }
                _ => {
                    assert_eq!(request.method(), &tiny_http::Method::Delete);
                    assert!(
                        request
                            .headers()
                            .iter()
                            .any(|h| h.field.equiv("If-Match") && h.value.as_str() == "\"old\"")
                    );
                    let (status, code) = if i == 1 {
                        (503, "SlowDown")
                    } else {
                        (412, "PreconditionFailed")
                    };
                    request
                        .respond(
                            Response::from_string(format!("<Error><Code>{code}</Code></Error>"))
                                .with_status_code(status),
                        )
                        .unwrap();
                }
            }
        }
    });
    assert!(fs.unlink(1, "file", false).await.is_err());
    assert!(matches!(fs.flush_all().await, Err(Error::Fs(libc::ESTALE))));
    task.join().unwrap();
}

#[tokio::test]
async fn sdk_range_rejects_contradictory_etag() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let s = client(&server);
    let task = std::thread::spawn(move || {
        let request = server.recv_timeout(DEADLINE).unwrap().unwrap();
        assert!(
            request
                .headers()
                .iter()
                .any(|x| x.field.equiv("If-Match") && x.value.as_str() == "\"A\"")
        );
        request
            .respond(
                Response::from_data(b"BBBB".to_vec())
                    .with_status_code(206)
                    .with_header(Header::from_bytes("Content-Range", "bytes 0-3/8").unwrap())
                    .with_header(Header::from_bytes("ETag", "\"B\"").unwrap()),
            )
            .unwrap();
    });
    let head = ObjectHead {
        size: 8,
        etag: "\"A\"".to_owned(),
        ..Default::default()
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let output =
        geesefs_rs::backend::RangeSink::new(tx, Budget::new(8).unwrap().reserve(4).await.unwrap());
    let read = timeout(
        DEADLINE,
        s.read_range_chunks("file", 0, 4, &head, &Budget::new(8).unwrap(), &output),
    )
    .await
    .unwrap();
    task.join().unwrap();
    let published = rx
        .try_recv()
        .ok()
        .map(|(_, b)| String::from_utf8_lossy(b.as_slice()).into_owned());
    assert!(matches!(read, Err(Error::InvalidResponse(_))));
    assert!(published.is_none());
}

#[tokio::test]
async fn read_only_options_suppress_multipart_expiry() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let mut config = MemoryStore::config(64);
    config.mount_options = vec!["ro".to_string()];
    config.endpoint = format!("http://{}", server.server_addr());
    config.validate().unwrap();
    let s = client(&server).with_options(&config).unwrap();
    let task = std::thread::spawn(move || {
        let Some(list) = server.recv_timeout(Duration::from_secs(2)).unwrap() else {
            return false;
        };
        list.respond(Response::from_string("<ListMultipartUploadsResult><IsTruncated>false</IsTruncated><Upload><Key>prefix/other</Key><UploadId>old</UploadId><Initiated>2000-01-01T00:00:00Z</Initiated></Upload></ListMultipartUploadsResult>")).unwrap();
        let Some(delete) = server.recv_timeout(Duration::from_secs(2)).unwrap() else {
            return false;
        };
        let abort = delete.method().as_str() == "DELETE" && delete.url().contains("uploadId=old");
        delete.respond(Response::empty(204)).unwrap();
        abort
    });
    let n = timeout(DEADLINE, s.expire_multipart(SystemTime::now()))
        .await
        .unwrap()
        .unwrap();
    let sent = task.join().unwrap();
    assert_eq!(n, 0);
    assert!(!sent);
}
