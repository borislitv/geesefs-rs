mod support;
use std::{
    collections::{BTreeMap, HashMap},
    io::{Cursor, Read},
    thread::JoinHandle,
    time::Duration,
};

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig, timeout::TimeoutConfig},
    primitives::ByteStream,
    types::CompletedPart,
};
use base64::Engine as _;
use geesefs_rs::{
    backend::{
        RangeSink,
        s3::{ObjectHead, S3},
    },
    budget::Budget,
    error::Error,
};
use tiny_http::{Header, Response, Server, StatusCode};

#[derive(Debug)]
struct Captured {
    method: String,
    url: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn capture(request: &mut tiny_http::Request) -> Captured {
    let mut captured = Captured {
        method: request.method().to_string(),
        url: request.url().to_owned(),
        headers: request
            .headers()
            .iter()
            .map(|header| {
                (
                    header.field.as_str().to_string().to_ascii_lowercase(),
                    header.value.as_str().to_owned(),
                )
            })
            .collect(),
        body: Vec::new(),
    };
    request.as_reader().read_to_end(&mut captured.body).unwrap();
    captured
}

fn server(
    status: u16,
    headers: &[(&str, &str)],
    body: &[u8],
    declared: Option<usize>,
) -> (S3, JoinHandle<Captured>) {
    server_reader(
        status,
        headers,
        Cursor::new(body.to_vec()),
        declared.unwrap_or(body.len()),
    )
}

fn server_reader(
    status: u16,
    headers: &[(&str, &str)],
    body: impl Read + Send + 'static,
    length: usize,
) -> (S3, JoinHandle<Captured>) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let headers: Vec<_> = headers
        .iter()
        .map(|(name, value)| Header::from_bytes(name.as_bytes(), value.as_bytes()).unwrap())
        .collect();
    let task = std::thread::spawn(move || {
        let mut request = server
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("SDK did not send expected request");
        let captured = capture(&mut request);
        let _ = request.respond(
            Response::new(StatusCode(status), headers, body, Some(length), None)
                .with_chunked_threshold(usize::MAX),
        );
        captured
    });
    (backend(endpoint), task)
}

#[derive(Debug)]
struct CloseConnection;

impl aws_smithy_runtime_api::client::interceptors::Intercept for CloseConnection {
    fn name(&self) -> &'static str {
        "CloseDisposableTestConnection"
    }

    fn modify_before_signing(
        &self,
        context: &mut aws_smithy_runtime_api::client::interceptors::context::BeforeTransmitInterceptorContextMut<'_>,
        _: &aws_smithy_runtime_api::client::runtime_components::RuntimeComponents,
        _: &mut aws_smithy_types::config_bag::ConfigBag,
    ) -> Result<(), aws_smithy_runtime_api::box_error::BoxError> {
        // A deliberately short body must produce EOF, not a keep-alive stall.
        context
            .request_mut()
            .headers_mut()
            .insert("connection", "close");
        Ok(())
    }
}

fn backend(endpoint: String) -> S3 {
    retrying_backend(endpoint, 1)
}

fn retrying_backend(endpoint: String, attempts: u32) -> S3 {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "disposable-access",
            "disposable-secret",
            None,
            None,
            "test-only",
        ))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .interceptor(CloseConnection)
        .retry_config(RetryConfig::standard().with_max_attempts(attempts))
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(3))
                .build(),
        )
        .build();
    S3::new(Client::from_conf(config), "bucket".into(), "prefix".into()).unwrap()
}

struct GatedBody {
    prefix: Cursor<Vec<u8>>,
    tail: Cursor<Vec<u8>>,
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: Option<std::sync::mpsc::Receiver<()>>,
}

impl Read for GatedBody {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let read = self.prefix.read(buffer)?;
        if read != 0 {
            return Ok(read);
        }
        if let Some(release) = self.release.take() {
            let _ = self.entered.take().unwrap().send(());
            release
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::TimedOut, error))?;
        }
        self.tail.read(buffer)
    }
}

fn file_server(body: impl Read + Send + 'static, length: usize) -> (S3, JoinHandle<Captured>) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let task = std::thread::spawn(move || {
        let request = server
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(request.method().to_string(), "HEAD");
        request
            .respond(
                Response::new(
                    StatusCode(200),
                    vec![Header::from_bytes("ETag", "\"generation-one\"").unwrap()],
                    Cursor::new(Vec::<u8>::new()),
                    Some(length),
                    None,
                )
                .with_chunked_threshold(usize::MAX),
            )
            .unwrap();
        let mut request = server
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let captured = capture(&mut request);
        let _ = request.respond(
            Response::new(
                StatusCode(206),
                vec![
                    Header::from_bytes("Content-Range", format!("bytes 0-{}/{length}", length - 1))
                        .unwrap(),
                ],
                body,
                Some(length),
                None,
            )
            .with_chunked_threshold(usize::MAX),
        );
        captured
    });
    (backend(endpoint), task)
}

async fn filesystem(
    store: S3,
) -> (
    std::sync::Arc<geesefs_rs::filesystem::Filesystem>,
    tempfile::TempDir,
) {
    use clap::Parser;
    use geesefs_rs::config::Config;
    let mut config = Config::try_parse_from([
        "geesefs-rs",
        "-f",
        "--list-type",
        "2",
        "--memory-limit",
        "32",
        "bucket",
        "/tmp/mount",
    ])
    .unwrap();
    config.no_detect = true;
    let store = store
        .with_static_credentials(Credentials::new(
            "disposable-access",
            "disposable-secret",
            None,
            None,
            "test-only",
        ))
        .with_options(&config)
        .unwrap()
        .initialize()
        .await
        .unwrap();
    support::disk_filesystem(config, std::sync::Arc::new(store)).await
}

fn observed_backend(store: S3) -> (S3, std::sync::Arc<geesefs_rs::filesystem::Filesystem>) {
    observed_backend_enabled(store, true)
}

fn observed_backend_enabled(
    store: S3,
    enabled: bool,
) -> (S3, std::sync::Arc<geesefs_rs::filesystem::Filesystem>) {
    use clap::Parser;
    use geesefs_rs::{config::Config, filesystem::Filesystem};
    let mut config = Config::try_parse_from([
        "geesefs-rs",
        "--metrics-listen=127.0.0.1:0",
        "--list-type=2",
        "--sdk-max-retries=1",
        "--http-timeout=3s",
        "--memory-limit=32",
        "bucket",
        "/tmp/mount",
    ])
    .unwrap();
    config.no_diagnostics = !enabled;
    let store = store.with_options(&config).unwrap();
    let fs = Filesystem::new(config, std::sync::Arc::new(store.clone())).unwrap();
    (store, fs)
}

fn observation(fs: &geesefs_rs::filesystem::Filesystem, name: &str) -> f64 {
    geesefs_rs::metrics::render(fs)
        .unwrap()
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then(|| value.parse().unwrap())
        })
        .unwrap_or_else(|| panic!("missing observation {name}"))
}

#[tokio::test]
async fn sdk_retries_are_attempts_of_one_header_scope_and_body_bytes_are_separate() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let (store, fs) = observed_backend(backend(format!("http://{}", server.server_addr())));
    let task = std::thread::spawn(move || {
        for attempt in 0..2 {
            let mut request = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            let captured = capture(&mut request);
            assert_eq!(captured.method, "GET");
            assert_eq!(captured.headers["range"], "bytes=0-3");
            assert_eq!(captured.headers["if-match"], "\"generation-one\"");
            let response = if attempt == 0 {
                Response::from_data(b"<Error><Code>ServiceUnavailable</Code></Error>".to_vec())
                    .with_status_code(503)
            } else {
                Response::from_data(b"abcd".to_vec())
                    .with_status_code(206)
                    .with_header(Header::from_bytes("Content-Range", "bytes 0-3/4").unwrap())
            };
            request.respond(response).unwrap();
        }
    });
    let budget = Budget::new(4).unwrap();
    let block = store
        .read_range("private-object-name", 0, 4, &head(4), &budget)
        .await
        .unwrap();
    assert_eq!(block.as_slice(), b"abcd");
    drop(block);
    task.join().unwrap();
    for (name, expected) in [
        (
            "geesefs_s3_requests_total{operation=\"get\",transport=\"sdk\"}",
            1.,
        ),
        (
            "geesefs_s3_attempts_total{operation=\"get\",transport=\"sdk\"}",
            2.,
        ),
        (
            "geesefs_s3_retries_total{operation=\"get\",transport=\"sdk\"}",
            1.,
        ),
        (
            "geesefs_stage_duration_seconds_count{stage=\"s3_get_headers\"}",
            1.,
        ),
        (
            "geesefs_stage_duration_seconds_count{stage=\"s3_get_stream\"}",
            1.,
        ),
        ("geesefs_s3_body_bytes_total", 4.),
        ("geesefs_stage_inflight{stage=\"s3_get_stream\"}", 0.),
    ] {
        assert_eq!(observation(&fs, name), expected, "{name}");
    }
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("private-object-name"));
    assert!(!text.contains("disposable-secret"));
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn short_get_body_is_a_failed_stream_with_no_leaked_scope_or_fabricated_complete_bytes() {
    let (store, task) = server(206, &[("Content-Range", "bytes 0-3/4")], b"ab", Some(4));
    let (store, fs) = observed_backend(store);
    let budget = Budget::new(4).unwrap();
    assert!(
        store
            .read_range("private-object-name", 0, 4, &head(4), &budget)
            .await
            .is_err()
    );
    task.join().unwrap();
    assert_eq!(
        observation(
            &fs,
            "geesefs_stage_completions_total{stage=\"s3_get_stream\",outcome=\"error\"}"
        ),
        1.
    );
    assert_eq!(
        observation(
            &fs,
            "geesefs_stage_completions_total{stage=\"s3_get_stream\",outcome=\"ok\"}"
        ),
        0.
    );
    assert_eq!(
        observation(&fs, "geesefs_stage_inflight{stage=\"s3_get_stream\"}"),
        0.
    );
    assert!(observation(&fs, "geesefs_s3_body_bytes_total") <= 2.);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn extended_listing_presigning_is_not_a_transmitted_get_attempt() {
    let (store, task) = server(
        200,
        &[],
        b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
        None,
    );
    let (store, fs) = observed_backend(store);
    store
        .with_list_type(geesefs_rs::config::ListType::Extended)
        .list("", Some("/"), None)
        .await
        .unwrap();
    assert!(task.join().unwrap().url.contains("list-type=ext-v1"));
    assert_eq!(
        observation(
            &fs,
            "geesefs_s3_attempts_total{operation=\"list\",transport=\"extension\"}"
        ),
        1.
    );
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("geesefs_s3_attempts_total{operation=\"get\""));
    assert_eq!(
        observation(
            &fs,
            "geesefs_stage_completions_total{stage=\"s3_list\",outcome=\"ok\"}"
        ),
        1.
    );
}

#[tokio::test]
async fn metrics_sdk_mutations_keep_their_operation_type() {
    let (store, task) = server(200, &[("ETag", "\"put\"")], b"", None);
    let (store, fs) = observed_backend(store);
    assert_eq!(
        store
            .put("new", ByteStream::from_static(b"payload"), HashMap::new())
            .await
            .unwrap(),
        "\"put\""
    );
    assert_eq!(task.join().unwrap().method, "PUT");
    assert_eq!(
        observation(
            &fs,
            "geesefs_s3_attempts_total{operation=\"put\",transport=\"sdk\"}"
        ),
        1.
    );
    assert!(
        !geesefs_rs::metrics::render(&fs)
            .unwrap()
            .contains("operation=\"write\"")
    );
}

#[tokio::test]
async fn metrics_s3_copy_delete_and_multipart_are_distinct_executions() {
    for (operation, method, body) in [
        (
            "copy",
            "PUT",
            "<CopyObjectResult><ETag>\"copied\"</ETag></CopyObjectResult>",
        ),
        ("delete", "DELETE", ""),
        (
            "multipart_create",
            "POST",
            "<InitiateMultipartUploadResult><UploadId>upload</UploadId></InitiateMultipartUploadResult>",
        ),
        ("multipart_upload", "PUT", ""),
        (
            "multipart_copy",
            "PUT",
            "<CopyPartResult><ETag>\"copied\"</ETag></CopyPartResult>",
        ),
        (
            "multipart_complete",
            "POST",
            "<CompleteMultipartUploadResult><ETag>\"complete\"</ETag></CompleteMultipartUploadResult>",
        ),
        ("multipart_abort", "DELETE", ""),
    ] {
        let http = Server::http("127.0.0.1:0").unwrap();
        let (store, fs) = observed_backend(backend(format!("http://{}", http.server_addr())));
        let task = std::thread::spawn(move || {
            if operation == "copy" {
                // The configured copy path verifies the source generation first.
                let request = http.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
                assert_eq!(request.method().as_str(), "HEAD");
                request
                    .respond(Response::new(
                        StatusCode(200),
                        vec![Header::from_bytes("ETag", "\"old\"").unwrap()],
                        Cursor::new(Vec::<u8>::new()),
                        Some(7),
                        None,
                    ))
                    .unwrap();
            }
            let mut request = http.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            let captured = capture(&mut request);
            request
                .respond(
                    Response::from_string(body)
                        .with_header(Header::from_bytes("ETag", "\"part\"").unwrap()),
                )
                .unwrap();
            captured
        });
        match operation {
            "copy" => {
                store.copy("old", "new", "\"old\"").await.unwrap();
            }
            "delete" => store.delete("new").await.unwrap(),
            "multipart_create" => {
                store.begin_upload("new", HashMap::new(), 7).await.unwrap();
            }
            "multipart_upload" => {
                store
                    .upload_part("new", "upload", 1, ByteStream::from_static(b"payload"))
                    .await
                    .unwrap();
            }
            "multipart_copy" => {
                store
                    .copy_part("new", "upload", 1, "old", 0..=6, "\"old\"")
                    .await
                    .unwrap();
            }
            "multipart_complete" => {
                let part = CompletedPart::builder()
                    .part_number(1)
                    .e_tag("\"part\"")
                    .build();
                store
                    .complete_upload("new", "upload", vec![part])
                    .await
                    .unwrap();
            }
            "multipart_abort" => store.abort_upload("new", "upload").await.unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(task.join().unwrap().method, method);
        for metric in ["geesefs_s3_requests_total", "geesefs_s3_attempts_total"] {
            assert_eq!(
                observation(
                    &fs,
                    &format!("{metric}{{operation=\"{operation}\",transport=\"sdk\"}}")
                ),
                1.,
                "{operation}"
            );
        }
    }
}

#[tokio::test]
async fn metrics_patch_presigning_does_not_fabricate_a_get_execution() {
    let (store, task) = server(200, &[], b"<PatchObjectResult><Object><ETag>\"patched\"</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></Object></PatchObjectResult>", None);
    let (store, fs) = observed_backend(store);
    let budget = Budget::new(7).unwrap();
    let result = store
        .patch(
            "file",
            0,
            budget.reserve(7).await.unwrap().copy(b"payload").unwrap(),
            "\"old\"",
            None,
        )
        .await
        .unwrap();
    assert_eq!(result.etag, "\"patched\"");
    assert_eq!(task.join().unwrap().method, "PATCH");
    assert_eq!(
        observation(
            &fs,
            "geesefs_s3_requests_total{operation=\"patch\",transport=\"extension\"}"
        ),
        1.
    );
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("operation=\"get\""));
}

#[tokio::test]
async fn reconfiguring_observation_does_not_retain_an_old_sdk_observer() {
    for enabled in [true, false] {
        let (store, task) = server(206, &[("Content-Range", "bytes 0-3/4")], b"abcd", None);
        let (store, old) = observed_backend(store);
        let (store, current) = observed_backend_enabled(store, enabled);
        let budget = Budget::new(4).unwrap();
        assert_eq!(
            store
                .read_range("file", 0, 4, &head(4), &budget)
                .await
                .unwrap()
                .as_slice(),
            b"abcd"
        );
        task.join().unwrap();
        assert!(
            !geesefs_rs::metrics::render(&old)
                .unwrap()
                .contains("geesefs_s3_attempts_total{")
        );
        let text = geesefs_rs::metrics::render(&current).unwrap();
        if enabled {
            assert_eq!(
                observation(
                    &current,
                    "geesefs_s3_attempts_total{operation=\"get\",transport=\"sdk\"}"
                ),
                1.
            );
            assert!(!text.contains("geesefs_s3_retries_total{"));
        } else {
            assert_eq!(observation(&current, "geesefs_diagnostics_enabled"), 0.);
            assert!(!text.contains("geesefs_s3_attempts"));
        }
        assert_eq!(budget.used(), 0);
    }
}

#[tokio::test]
#[ignore = "explicit SDK observer-cost diagnostic; localhost HTTP, not production or Go acceptance"]
async fn sdk_observer_cost_diagnostic() {
    use std::time::Instant;
    let enabled = std::env::var("GEESEFS_OBSERVER_ENABLED").unwrap_or_else(|_| "1".into()) == "1";
    let calls: usize = std::env::var("GEESEFS_OBSERVER_CALLS")
        .unwrap_or_else(|_| "2000".into())
        .parse()
        .unwrap();
    assert!((100..=10000).contains(&calls));
    const LENGTH: usize = 128 * 1024;
    const WARM: usize = 100;
    let server = Server::http("127.0.0.1:0").unwrap();
    // Reuse the SDK client and connection rather than benchmark client setup.
    let client = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "disposable-access",
            "disposable-secret",
            None,
            None,
            "test-only",
        ))
        .endpoint_url(format!("http://{}", server.server_addr()))
        .force_path_style(true)
        .build();
    let (store, fs) = observed_backend_enabled(
        S3::new(Client::from_conf(client), "bucket".into(), "prefix".into()).unwrap(),
        enabled,
    );
    let task = std::thread::spawn(move || {
        for _ in 0..calls + WARM {
            let request = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .expect("missing diagnostic GET");
            assert_eq!(request.method().as_str(), "GET");
            assert!(
                request
                    .headers()
                    .iter()
                    .any(|h| h.field.equiv("range") && h.value.as_str() == "bytes=0-131071")
            );
            request
                .respond(
                    Response::from_data(vec![73; LENGTH])
                        .with_status_code(206)
                        .with_header(
                            Header::from_bytes("Content-Range", "bytes 0-131071/131072").unwrap(),
                        )
                        .with_chunked_threshold(usize::MAX),
                )
                .unwrap();
        }
    });
    let budget = Budget::new(LENGTH).unwrap();
    let head = head(LENGTH as u64);
    let cpu_ticks = || {
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        let fields: Vec<_> = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .collect();
        [
            fields[11].parse::<u64>().unwrap(),
            fields[12].parse::<u64>().unwrap(),
        ]
    };
    for _ in 0..WARM {
        let block = store
            .read_range("private-object-name", 0, LENGTH, &head, &budget)
            .await
            .unwrap();
        assert_eq!(block.as_slice(), &[73; LENGTH]);
    }
    let before = cpu_ticks();
    let start = Instant::now();
    let mut latencies = Vec::with_capacity(calls);
    for _ in 0..calls {
        let start = Instant::now();
        let block = store
            .read_range("private-object-name", 0, LENGTH, &head, &budget)
            .await
            .unwrap();
        assert_eq!(block.as_slice(), &[73; LENGTH]);
        latencies.push(start.elapsed().as_nanos());
    }
    let wall = start.elapsed().as_nanos();
    let after = cpu_ticks();
    task.join().unwrap();
    assert_eq!(budget.used(), 0);
    if enabled {
        assert_eq!(
            observation(
                &fs,
                "geesefs_s3_attempts_total{operation=\"get\",transport=\"sdk\"}"
            ),
            (calls + WARM) as f64
        );
        assert_eq!(
            observation(&fs, "geesefs_s3_body_bytes_total"),
            ((calls + WARM) * LENGTH) as f64
        );
    }
    println!(
        "observer_cost_json={}",
        serde_json::json!({
            "mode": "sdk", "enabled": enabled, "calls": calls, "wall_ns": wall, "latencies_ns": latencies,
            "cpu_user_ticks": after[0] - before[0], "cpu_system_ticks": after[1] - before[1],
            "clock_ticks_per_second": rustix::param::clock_ticks_per_second(),
            "scope": "whole fixture process: SDK, runtime and localhost tiny_http; system allocator, no TLS or FUSE"
        })
    );
}

#[tokio::test]
async fn listing_resumes_from_an_exclusive_confined_name_on_the_wire() {
    use geesefs_rs::config::ListType;
    for mode in [ListType::V1, ListType::V2, ListType::Extended] {
        let xml = b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/dir/z</Key><Size>7</Size></Contents></ListBucketResult>";
        let (store, task) = server(200, &[], xml, None);
        let result = store
            .with_list_type(mode)
            .list_after("dir/", Some("/"), None, Some("dir/a& space"))
            .await;
        let captured = task.join().unwrap();
        let page = result.unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "dir/z");
        assert_eq!(page.objects[0].size, 7);
        let url = reqwest::Url::parse(&format!("http://fixture{}", captured.url)).unwrap();
        let query: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        let bound = if mode == ListType::V1 {
            "marker"
        } else {
            "start-after"
        };
        assert_eq!(query["prefix"], "prefix/dir/");
        assert_eq!(query[bound], "prefix/dir/a& space");
        assert!(!query.contains_key("continuation-token"));
    }
}

#[tokio::test]
async fn v2_and_extended_continuation_tokens_are_not_replaced_with_key_bounds() {
    use geesefs_rs::config::ListType;
    for mode in [ListType::V2, ListType::Extended] {
        let xml = b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/dir/z</Key><Size>7</Size></Contents></ListBucketResult>";
        let (store, task) = server(200, &[], xml, None);
        let result = store
            .with_list_type(mode)
            .list_after("dir/", Some("/"), Some("opaque+/& token"), Some("dir/a"))
            .await;
        let captured = task.join().unwrap();
        let page = result.unwrap();
        assert_eq!(page.objects[0].key, "dir/z");
        let url = reqwest::Url::parse(&format!("http://fixture{}", captured.url)).unwrap();
        let query: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["continuation-token"], "opaque+/& token");
        assert!(!query.contains_key("marker"));
        assert!(!query.contains_key("start-after"));
    }
}

#[tokio::test]
async fn a_v1_resume_must_not_repeat_its_initial_marker() {
    use geesefs_rs::config::ListType;
    let xml = b"<ListBucketResult><IsTruncated>true</IsTruncated><NextMarker>prefix/dir/a</NextMarker></ListBucketResult>";
    let (store, task) = server(200, &[], xml, None);
    let result = store
        .with_list_type(ListType::V1)
        .list_after("dir/", Some("/"), None, Some("dir/a"))
        .await;
    task.join().unwrap();
    assert!(
        matches!(result, Err(Error::InvalidResponse(message)) if message.contains("missing/repeated listing token"))
    );
}

#[tokio::test]
async fn a_complete_body_prefix_is_visible_before_the_conditional_get_finishes() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, server) = server_reader(
        206,
        &[("Content-Range", "bytes 3-524290/524302")],
        body,
        expected.len(),
    );
    let data = Budget::new(expected.len()).unwrap();
    let local = Budget::new(expected.len()).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(2);
    let output = RangeSink::new(sender, data.reserve(expected.len()).await.unwrap());
    let load = tokio::spawn(async move {
        store
            .read_range_chunks("file", 3, 4 * CHUNK, &head(524302), &local, &output)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), received.recv()).await;
    let completed_early = load.is_finished();
    release.send(()).unwrap();
    let mut blocks = first
        .as_ref()
        .ok()
        .and_then(|value| value.as_ref())
        .map(|(at, block)| (*at, block.clone()))
        .into_iter()
        .collect::<Vec<_>>();
    while let Some(block) = tokio::time::timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
    {
        blocks.push(block);
    }
    let outcome = tokio::time::timeout(Duration::from_secs(3), load)
        .await
        .unwrap()
        .unwrap();
    let captured = server.join().unwrap();
    outcome.unwrap();
    let (offset, prefix) = first
        .expect("a complete 128 KiB body prefix must be published before the GET tail is released")
        .unwrap();
    assert!(
        !completed_early,
        "the same producer must still own the unfinished GET"
    );
    assert_eq!(offset, 3);
    assert_eq!(prefix.as_slice(), &expected[..CHUNK]);
    assert_eq!(captured.headers["range"], "bytes=3-524290");
    assert_eq!(captured.headers["if-match"], "\"generation-one\"");
    let mut next = 3;
    let mut observed = Vec::new();
    for (offset, block) in &blocks {
        assert_eq!(*offset, next);
        observed.extend_from_slice(block.as_slice());
        next += block.as_slice().len() as u64;
    }
    assert_eq!(observed, expected);
    assert_eq!(
        data.used(),
        expected.len(),
        "published fragments must retain the whole admitted GET charge"
    );
    drop(prefix);
    drop(blocks);
    assert_eq!(data.used(), 0);
}

#[tokio::test]
async fn releasing_an_independent_prefix_does_not_pin_the_remaining_get_reservation() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..2 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, server) = server_reader(
        206,
        &[("Content-Range", "bytes 0-262143/262144")],
        body,
        expected.len(),
    );
    let data = Budget::new(expected.len()).unwrap();
    let local = Budget::new(expected.len()).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(1);
    let output = RangeSink::new(sender, data.reserve(expected.len()).await.unwrap());
    let load = tokio::spawn(async move {
        store
            .read_range_chunks(
                "file",
                0,
                2 * CHUNK,
                &head((2 * CHUNK) as u64),
                &local,
                &output,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    let (offset, prefix) = tokio::time::timeout(Duration::from_secs(2), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(offset, 0);
    assert_eq!(prefix.as_slice(), &expected[..CHUNK]);
    let small_view = prefix.slice(7..8);
    drop(prefix);
    let with_view_and_unfilled_tail = data.used();
    drop(small_view);
    let after_prefix_release = data.used();

    // Finish the actual HTTP exchange before asserting the new lifetime contract.
    release.send(()).unwrap();
    let (offset, tail) = tokio::time::timeout(Duration::from_secs(2), received.recv())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), load)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.join().unwrap();
    assert_eq!(offset, CHUNK as u64);
    assert_eq!(tail.as_slice(), &expected[CHUNK..]);
    let tail_view = tail.slice(13..14);
    drop(tail);
    let with_tail_view = data.used();
    drop(tail_view);

    assert_eq!(with_view_and_unfilled_tail, 2 * CHUNK);
    assert_eq!(
        after_prefix_release, CHUNK,
        "a freed independent prefix must release its own backing charge"
    );
    assert_eq!(
        with_tail_view, CHUNK,
        "a small view retains its full backing"
    );
    assert_eq!(data.used(), 0);
}

#[tokio::test]
async fn cancelling_a_blocked_delivery_releases_only_unpublished_allocations() {
    let data = Budget::new(12).unwrap();
    let local = Budget::new(12).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(1);
    let output = RangeSink::new(sender, data.reserve(12).await.unwrap());
    output
        .send(0, local.reserve(4).await.unwrap().copy(b"keep").unwrap())
        .await
        .unwrap();
    let (entered, pending) = tokio::sync::oneshot::channel();
    let load = tokio::spawn({
        let local = local.clone();
        async move {
            let block = local.reserve(4).await.unwrap().copy(b"drop").unwrap();
            let mut delivery = Box::pin(output.send(4, block));
            std::future::poll_fn(|context| {
                assert!(std::future::Future::poll(delivery.as_mut(), context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            entered.send(()).unwrap();
            delivery.await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data.used(), 12);
    assert_eq!(local.used(), 8);
    load.abort();
    assert!(load.await.unwrap_err().is_cancelled());
    assert_eq!(
        data.used(),
        4,
        "only the published backing remains admitted"
    );
    assert_eq!(local.used(), 4);
    let (offset, block) = received.recv().await.unwrap();
    assert_eq!(offset, 0);
    assert_eq!(block.as_slice(), b"keep");
    assert!(received.recv().await.is_none());
    let view = block.slice(1..2);
    drop(block);
    assert_eq!(data.used(), 4);
    drop(view);
    assert_eq!(data.used(), 0);
    assert_eq!(local.used(), 0);
}

#[tokio::test]
async fn range_delivery_rejects_excess_bytes_without_publishing_or_losing_admission() {
    let data = Budget::new(4).unwrap();
    let local = Budget::new(8).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(2);
    let output = RangeSink::new(sender, data.reserve(4).await.unwrap());
    output
        .send(0, local.reserve(2).await.unwrap().copy(b"ok").unwrap())
        .await
        .unwrap();
    assert!(matches!(
        output
            .send(2, local.reserve(3).await.unwrap().copy(b"bad").unwrap())
            .await,
        Err(Error::Budget {
            requested: 3,
            limit: 2
        })
    ));
    assert_eq!(data.used(), 4);
    assert_eq!(local.used(), 2);
    drop(output);
    assert_eq!(data.used(), 2);
    let (offset, block) = received.recv().await.unwrap();
    assert_eq!(offset, 0);
    assert_eq!(block.as_slice(), b"ok");
    assert!(
        received.recv().await.is_none(),
        "excess bytes were not queued"
    );
    drop(block);
    assert_eq!(data.used(), 0);
    assert_eq!(local.used(), 0);
}

#[tokio::test]
async fn range_delivery_retains_admission_after_the_producer_has_finished() {
    let (store, server) = server(206, &[("Content-Range", "bytes 0-3/4")], b"abcd", None);
    let data = Budget::new(4).unwrap();
    let local = Budget::new(4).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(1);
    let output = RangeSink::new(sender, data.reserve(4).await.unwrap());
    store
        .read_range_chunks("file", 0, 4, &head(4), &local, &output)
        .await
        .unwrap();
    drop(output);
    let (offset, block) = received.recv().await.unwrap();
    server.join().unwrap();
    assert_eq!(offset, 0);
    assert_eq!(block.as_slice(), b"abcd");
    assert_eq!(
        data.used(),
        4,
        "delivery must transfer admission to its retained allocation"
    );
    drop(block);
    assert_eq!(data.used(), 0);
}

#[tokio::test]
async fn invalid_range_or_whole_body_checksum_never_publishes_a_fragment() {
    let bytes = vec![b'x'; 256 * 1024];
    for (range, checksum) in [
        ("bytes 1-262144/262145", None),
        ("bytes 0-262143/262144", Some("AAAAAA==")),
    ] {
        let mut headers = vec![("Content-Range", range)];
        if let Some(checksum) = checksum {
            headers.push(("x-amz-checksum-crc32", checksum));
        }
        let (store, server) = server(206, &headers, &bytes, None);
        let data = Budget::new(bytes.len()).unwrap();
        let local = Budget::new(bytes.len()).unwrap();
        let (sender, mut received) = tokio::sync::mpsc::channel(4);
        let output = RangeSink::new(sender, data.reserve(bytes.len()).await.unwrap());
        let result = store
            .read_range_chunks(
                "file",
                0,
                bytes.len(),
                &head(bytes.len() as u64),
                &local,
                &output,
            )
            .await;
        drop(output);
        server.join().unwrap();
        assert!(
            result.is_err(),
            "range and SDK checksum failures must remain errors"
        );
        assert!(
            received.recv().await.is_none(),
            "unvalidated bytes must not be published"
        );
        assert_eq!(data.used(), 0);
        assert_eq!(local.used(), 0);
    }
}

#[tokio::test]
async fn a_checksummed_prefix_waits_for_complete_sdk_validation() {
    use base64::Engine;
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..2 * CHUNK).map(|at| (at % 251) as u8).collect();
    let checksum =
        base64::engine::general_purpose::STANDARD.encode(crc32fast::hash(&expected).to_be_bytes());
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, server) = server_reader(
        206,
        &[
            ("Content-Range", "bytes 0-262143/262144"),
            ("x-amz-checksum-crc32", &checksum),
        ],
        body,
        expected.len(),
    );
    let data = Budget::new(expected.len()).unwrap();
    let local = Budget::new(expected.len()).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(4);
    let output = RangeSink::new(sender, data.reserve(expected.len()).await.unwrap());
    let load = tokio::spawn(async move {
        store
            .read_range_chunks(
                "file",
                0,
                2 * CHUNK,
                &head((2 * CHUNK) as u64),
                &local,
                &output,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    let early = tokio::time::timeout(Duration::from_millis(500), received.recv()).await;
    release.send(()).unwrap();
    let mut observed = Vec::new();
    if let Ok(Some((_, block))) = &early {
        observed.extend_from_slice(block.as_slice());
    }
    while let Some((_, block)) = tokio::time::timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
    {
        observed.extend_from_slice(block.as_slice());
    }
    let result = tokio::time::timeout(Duration::from_secs(3), load)
        .await
        .unwrap()
        .unwrap();
    server.join().unwrap();
    result.unwrap();
    assert!(
        early.is_err(),
        "a whole-body checksum must be validated before any prefix is exposed"
    );
    assert_eq!(observed, expected);
    assert_eq!(data.used(), 0);
}

#[tokio::test]
async fn filesystem_reply_publishes_a_body_prefix_while_its_get_remains_owned() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, task) = file_server(body, expected.len());
    let (fs, _directory) = filesystem(store).await;
    let ino = fs.lookup(1, "file").await.unwrap().ino;
    let (ready, received) = tokio::sync::oneshot::channel();
    let load = tokio::spawn({
        let fs = fs.clone();
        async move {
            fs.read_reply(ino, 0, CHUNK, move |result| {
                let _ = ready.send(result);
            })
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    let early = tokio::time::timeout(Duration::from_secs(2), received).await;
    let completed_early = load.is_finished();
    release.send(()).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(3), load)
        .await
        .unwrap()
        .unwrap();
    let captured = task.join().unwrap();
    assert!(outcome.is_none());
    let block = early
        .expect("FUSE-core requested bytes must be published before the GET body finishes")
        .unwrap()
        .unwrap();
    assert!(
        !completed_early,
        "the original admitted future must own the remaining body"
    );
    assert_eq!(block.as_slice(), &expected[..CHUNK]);
    assert_eq!(captured.headers["range"], "bytes=0-524287");
    assert_eq!(captured.headers["if-match"], "\"generation-one\"");
    assert!(fs.effective_budgets().data_used_bytes <= fs.effective_budgets().data_shared_bytes);
    fs.drain_disk_cache(Duration::from_secs(10)).await.unwrap();
    let following = tokio::time::timeout(
        Duration::from_secs(3),
        fs.read(ino, CHUNK as u64 + 7, CHUNK),
    )
    .await
    .expect("an already cached unaligned fragment span must not wait for another GET")
    .expect("an already cached unaligned fragment span must not require another GET");
    assert_eq!(following.as_slice(), &expected[CHUNK + 7..2 * CHUNK + 7]);
    fs.write(ino, CHUNK as u64 + 3, b"changed").await.unwrap();
    let changed = tokio::time::timeout(Duration::from_secs(3), fs.read(ino, CHUNK as u64 + 3, 7))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(changed.as_slice(), b"changed");
    assert_eq!(following.as_slice(), &expected[CHUNK + 7..2 * CHUNK + 7]);
}

#[tokio::test]
async fn a_short_body_publishes_only_complete_prefixes_and_releases_unpublished_charge() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..2 * CHUNK).map(|at| (at % 251) as u8).collect();
    for length in [CHUNK - 1, CHUNK + 17] {
        let (store, task) = server(
            206,
            &[("Content-Range", "bytes 0-262143/262144")],
            &expected[..length],
            Some(expected.len()),
        );
        let data = Budget::new(expected.len()).unwrap();
        let local = Budget::new(expected.len()).unwrap();
        let (sender, mut received) = tokio::sync::mpsc::channel(2);
        let output = RangeSink::new(sender, data.reserve(expected.len()).await.unwrap());
        let result = store
            .read_range_chunks(
                "file",
                0,
                expected.len(),
                &head(expected.len() as u64),
                &local,
                &output,
            )
            .await;
        drop(output);
        task.join().unwrap();
        assert!(
            matches!(
                result,
                Err(Error::Backend {
                    operation: "GET body",
                    ..
                })
            ),
            "a truncated body must remain an observable body error: {result:?}"
        );
        let mut blocks = Vec::new();
        while let Some(block) = tokio::time::timeout(Duration::from_secs(3), received.recv())
            .await
            .unwrap()
        {
            blocks.push(block);
        }
        assert_eq!(
            blocks.len(),
            length / CHUNK,
            "an incomplete fragment must never be published"
        );
        for (offset, block) in &blocks {
            assert_eq!(*offset, 0);
            assert_eq!(block.as_slice(), &expected[..CHUNK]);
        }
        assert_eq!(local.used(), blocks.len() * CHUNK);
        assert_eq!(data.used(), blocks.len() * CHUNK);
        drop(blocks);
        assert_eq!(local.used(), 0);
        assert_eq!(data.used(), 0);
    }
}

#[tokio::test]
async fn closing_delivery_after_a_prefix_cancels_the_get_without_losing_its_pinned_owner() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, task) = server_reader(
        206,
        &[("Content-Range", "bytes 0-524287/524288")],
        body,
        expected.len(),
    );
    let data = Budget::new(expected.len()).unwrap();
    let local = Budget::new(expected.len()).unwrap();
    let (sender, mut received) = tokio::sync::mpsc::channel(1);
    let output = RangeSink::new(sender, data.reserve(expected.len()).await.unwrap());
    let load = tokio::spawn({
        let local = local.clone();
        async move {
            store
                .read_range_chunks(
                    "file",
                    0,
                    4 * CHUNK,
                    &head((4 * CHUNK) as u64),
                    &local,
                    &output,
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    let (_, block) = tokio::time::timeout(Duration::from_secs(2), received.recv())
        .await
        .unwrap()
        .unwrap();
    drop(received);
    release.send(()).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), load)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Cancelled)
    ));
    task.join().unwrap();
    assert_eq!(block.as_slice(), &expected[..CHUNK]);
    assert_eq!(data.used(), CHUNK);
    assert_eq!(local.used(), CHUNK);
    drop(block);
    assert_eq!(data.used(), 0);
    assert_eq!(local.used(), 0);
}

#[tokio::test]
async fn a_streamed_multichunk_reply_precedes_optional_population_waits() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..2 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, source_started) = tokio::sync::oneshot::channel();
    let (send_body, body_allowed) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(Vec::new()),
        tail: Cursor::new(expected.clone()),
        entered: Some(entered),
        release: Some(body_allowed),
    };
    let (store, server) = file_server(body, expected.len());
    let (fs, _directory) = filesystem(store).await;
    let ino = fs.lookup(1, "file").await.unwrap().ino;
    let (ready, received) = tokio::sync::oneshot::channel();
    let load = tokio::spawn({
        let fs = fs.clone();
        async move {
            fs.read_reply_data(ino, 0, 2 * CHUNK, |result| {
                ready
                    .send((
                        result.map(<[u8]>::to_vec),
                        fs.disk_read_decisions()
                            [geesefs_rs::read::DiskDecision::NamespaceContended as usize],
                    ))
                    .unwrap();
            })
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), source_started)
        .await
        .unwrap()
        .unwrap();
    let (locked, lock_ready) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let locker = std::thread::spawn({
        let fs = fs.clone();
        move || {
            let _namespace = fs.namespace.lock().unwrap();
            locked.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(3)).unwrap();
        }
    });
    lock_ready.recv_timeout(Duration::from_secs(2)).unwrap();
    send_body.send(()).unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(2), received).await;
    let observed = tokio::time::timeout(Duration::from_secs(2), async {
        while !load.is_finished()
            && fs.disk_read_decisions()[geesefs_rs::read::DiskDecision::NamespaceContended as usize]
                == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    release.send(()).unwrap();
    locker.join().unwrap();
    observed.unwrap();
    let (bytes, population_waits) = reply.unwrap().unwrap();
    assert_eq!(bytes.unwrap(), expected);
    assert_eq!(
        population_waits, 0,
        "a single GET's later required chunks must be delivered before optional population can wait"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), load)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    let captured = server.join().unwrap();
    assert_eq!(captured.method, "GET");
    assert_eq!(captured.headers["range"], "bytes=0-262143");
    fs.drain_disk_cache(Duration::from_secs(3)).await.unwrap();
    // The only source server has exited. A hole/refetch cannot accidentally
    // pass by obtaining the same bytes from a second source exchange.
    assert_eq!(
        fs.read(ino, 0, expected.len()).await.unwrap().as_slice(),
        expected
    );
}

#[tokio::test]
async fn filesystem_keeps_a_valid_prefix_after_tail_failure_or_cancellation() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    for cancel in [false, true] {
        let (entered, at_tail) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let body = GatedBody {
            prefix: Cursor::new(expected[..CHUNK].to_vec()),
            tail: Cursor::new(expected[CHUNK..CHUNK + 17].to_vec()),
            entered: Some(entered),
            release: Some(wait),
        };
        let (store, task) = file_server(body, expected.len());
        let (fs, _directory) = filesystem(store).await;
        let ino = fs.lookup(1, "file").await.unwrap().ino;
        let (ready, received) = tokio::sync::oneshot::channel();
        let load = tokio::spawn({
            let fs = fs.clone();
            async move {
                fs.read_reply(ino, 0, CHUNK, move |result| {
                    let _ = ready.send(result);
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), at_tail)
            .await
            .unwrap()
            .unwrap();
        let block = tokio::time::timeout(Duration::from_secs(2), received)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(block.as_slice(), &expected[..CHUNK]);
        assert!(!load.is_finished());
        if cancel {
            load.abort();
            assert!(
                tokio::time::timeout(Duration::from_secs(3), load)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            let tail = tokio::time::timeout(Duration::from_secs(3), load)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    tail,
                    Some(Error::Backend {
                        operation: "GET body",
                        ..
                    })
                ),
                "a late body failure must remain observable after the successful reply: {tail:?}"
            );
        }
        task.join().unwrap();
        fs.drain_disk_cache(Duration::from_secs(3)).await.unwrap();
        let funding = fs.effective_budgets().disk_cache_funding_bytes;
        tokio::time::timeout(Duration::from_secs(3), async {
            while fs.effective_budgets().data_used_bytes != funding + CHUNK {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("only fixed L2 funding and the published reply may remain");
        // Cancellation may precede optional population. A completed tail error,
        // however, must preserve the validated prefix already submitted to Foyer.
        if !cancel {
            let hit = tokio::time::timeout(Duration::from_secs(3), fs.read(ino, 3, 7))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(hit.as_slice(), &expected[3..10]);
        }
        assert_eq!(block.as_slice(), &expected[..CHUNK]);
        drop(block);
        assert_eq!(fs.effective_budgets().data_used_bytes, funding);
    }
}

#[tokio::test]
async fn borrowed_wire_reply_shares_admission_and_survives_tail_failure_or_cancellation() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    for cancel in [false, true] {
        let (entered, at_tail) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let body = GatedBody {
            prefix: Cursor::new(expected[..CHUNK].to_vec()),
            tail: Cursor::new(expected[CHUNK..CHUNK + 17].to_vec()),
            entered: Some(entered),
            release: Some(wait),
        };
        let (store, server) = file_server(body, expected.len());
        let (fs, _directory) = filesystem(store).await;
        let ino = fs.lookup(1, "file").await.unwrap().ino;
        let (ready, received) = tokio::sync::oneshot::channel();
        let load = tokio::spawn({
            let fs = fs.clone();
            async move {
                fs.read_reply_data(ino, 7, 4096, |result| {
                    ready
                        .send((
                            result.map(<[u8]>::to_vec),
                            fs.effective_budgets().data_used_bytes,
                        ))
                        .unwrap();
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), at_tail)
            .await
            .unwrap()
            .unwrap();
        let (bytes, charge) = tokio::time::timeout(Duration::from_secs(2), received)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes.unwrap(), expected[7..4103]);
        assert_eq!(
            charge,
            fs.effective_budgets().disk_cache_funding_bytes + expected.len() + 16 * 1024,
            "borrowed wire replies reuse GET ownership; only fixed L2 funding and four 4-KiB gap-pipeline credits are additional"
        );
        assert!(!load.is_finished());
        if cancel {
            load.abort();
            assert!(
                tokio::time::timeout(Duration::from_secs(3), load)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            let tail = tokio::time::timeout(Duration::from_secs(3), load)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    tail,
                    Some(Error::Backend {
                        operation: "GET body",
                        ..
                    })
                ),
                "borrowed publication must preserve late body errors: {tail:?}"
            );
        }
        server.join().unwrap();
        fs.drain_disk_cache(Duration::from_secs(3)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while fs.effective_budgets().data_used_bytes
                != fs.effective_budgets().disk_cache_funding_bytes
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("no decoded payload may survive borrowed reply cleanup");
        if !cancel {
            assert_eq!(
                fs.read(ino, 7, 4096).await.unwrap().as_slice(),
                &expected[7..4103]
            );
        }
    }
}

#[tokio::test]
async fn borrowed_wire_reply_composes_fragments_before_publishing_complete_bytes() {
    const CHUNK: usize = 128 * 1024;
    let expected: Vec<u8> = (0..4 * CHUNK).map(|at| (at % 251) as u8).collect();
    let (entered, at_tail) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let body = GatedBody {
        prefix: Cursor::new(expected[..CHUNK].to_vec()),
        tail: Cursor::new(expected[CHUNK..].to_vec()),
        entered: Some(entered),
        release: Some(wait),
    };
    let (store, server) = file_server(body, expected.len());
    let (fs, _directory) = filesystem(store).await;
    let ino = fs.lookup(1, "file").await.unwrap().ino;
    let (ready, mut received) = tokio::sync::oneshot::channel();
    let load = tokio::spawn({
        let fs = fs.clone();
        async move {
            fs.read_reply_data(ino, CHUNK as u64 - 7, 21, |result| {
                ready.send(result.map(<[u8]>::to_vec)).unwrap();
            })
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), at_tail)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        received.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), received)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        expected[CHUNK - 7..CHUNK + 14]
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), load)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    server.join().unwrap();
    fs.drain_disk_cache(Duration::from_secs(3)).await.unwrap();
    assert_eq!(
        fs.effective_budgets().data_used_bytes,
        fs.effective_budgets().disk_cache_funding_bytes
    );
}

fn head(size: u64) -> ObjectHead {
    ObjectHead {
        size,
        etag: "\"generation-one\"".into(),
        metadata: HashMap::new(),
        ..Default::default()
    }
}

#[tokio::test]
async fn actual_conditional_unaligned_range_and_eof() {
    let (store, task) = server(206, &[("Content-Range", "bytes 3-6/10")], b"3456", None);
    let budget = Budget::new(16).unwrap();
    let block = store
        .read_range("file", 3, 4, &head(10), &budget)
        .await
        .unwrap();
    assert_eq!(block.as_slice(), b"3456");
    assert_eq!(budget.used(), 4);
    let captured = task.join().unwrap();
    assert_eq!(captured.method, "GET");
    assert_eq!(captured.url, "/bucket/prefix/file?x-id=GetObject");
    assert_eq!(captured.headers["range"], "bytes=3-6");
    assert_eq!(
        captured.headers.get("if-match").map(String::as_str),
        Some("\"generation-one\""),
        "GET must retain its source generation condition"
    );
    assert!(captured.headers["authorization"].starts_with("AWS4-HMAC-SHA256 "));
    // No HTTP request is possible after the owned server has exited.
    let eof = store
        .read_range("file", 10, 100, &head(10), &budget)
        .await
        .unwrap();
    assert!(eof.as_slice().is_empty());
    drop(block);
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn stored_gzip_is_returned_verbatim_not_decompressed() {
    // A complete gzip member for ASCII "hello", not a generated expectation.
    let gzip = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\x03\xcb\x48\xcd\xc9\xc9\x07\x00\x86\xa6\x10\x36\x05\x00\x00\x00";
    let (store, task) = server(
        206,
        &[
            ("Content-Range", "bytes 0-24/25"),
            ("Content-Encoding", "gzip"),
        ],
        gzip,
        None,
    );
    let block = store
        .read_range("archive", 0, 100, &head(25), &Budget::new(32).unwrap())
        .await
        .unwrap();
    assert_eq!(block.as_slice(), gzip);
    task.join().unwrap();
}

#[tokio::test]
async fn short_or_wrong_range_body_never_publishes_a_block_or_leaks_budget() {
    for (range, body, declared) in [
        ("bytes 0-3/4", b"ab".as_slice(), Some(4)),
        ("bytes 1-4/5", b"abcd".as_slice(), None),
    ] {
        let (store, task) = server(206, &[("Content-Range", range)], body, declared);
        let budget = Budget::new(8).unwrap();
        assert!(
            store
                .read_range("file", 0, 4, &head(4), &budget)
                .await
                .is_err()
        );
        task.join().unwrap();
        assert_eq!(budget.used(), 0);
    }
}

#[tokio::test]
async fn access_error_preserves_modeled_code_and_releases_body_charge() {
    let (store, task) = server(
        403,
        &[("Content-Type", "application/xml")],
        b"<Error><Code>AccessDenied</Code><Message>fixture denial</Message></Error>",
        None,
    );
    let budget = Budget::new(8).unwrap();
    let error = store
        .read_range("file", 0, 4, &head(4), &budget)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::Backend { code, .. } if code == "AccessDenied"));
    assert_eq!(budget.used(), 0);
    task.join().unwrap();
}

#[tokio::test]
async fn multipart_copy_escapes_source_and_preserves_generation_condition() {
    let (store, task) = server(
        200,
        &[("Content-Type", "application/xml")],
        b"<CopyPartResult><ETag>\"copied\"</ETag></CopyPartResult>",
        None,
    );
    let part = store
        .copy_part(
            "new",
            "upload-fixture",
            2,
            "folder/a b%é",
            5..=9,
            "\"source-etag\"",
        )
        .await
        .unwrap();
    assert_eq!(part.part_number(), Some(2));
    assert_eq!(part.e_tag(), Some("\"copied\""));
    let captured = task.join().unwrap();
    assert_eq!(captured.method, "PUT");
    assert!(captured.url.contains("partNumber=2"));
    assert!(captured.url.contains("uploadId=upload-fixture"));
    assert_eq!(
        captured.headers["x-amz-copy-source"],
        "bucket/prefix/folder/a%20b%25%C3%A9"
    );
    assert_eq!(
        captured.headers["x-amz-copy-source-if-match"],
        "\"source-etag\""
    );
    assert_eq!(captured.headers["x-amz-copy-source-range"], "bytes=5-9");
}

#[tokio::test]
async fn embedded_200_completion_error_is_not_durability_success() {
    let (store, task) = server(
        200,
        &[("Content-Type", "application/xml")],
        b"<Error><Code>InternalError</Code><Message>injected completion failure</Message></Error>",
        None,
    );
    let parts = vec![
        CompletedPart::builder()
            .part_number(1)
            .e_tag("\"part\"")
            .build(),
    ];
    let error = store
        .complete_upload("new", "upload-fixture", parts)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Backend { code, .. } if code == "InternalError"));
    let captured = task.join().unwrap();
    assert_eq!(captured.method, "POST");
    let body = String::from_utf8(captured.body).unwrap();
    assert!(body.contains("<PartNumber>1</PartNumber>"));
    assert!(body.contains("part"));
}

#[tokio::test]
async fn put_and_head_retain_explicit_metadata() {
    let (store, task) = server(200, &[("ETag", "\"put\"")], b"", None);
    store
        .put(
            "new",
            ByteStream::from_static(b"payload"),
            HashMap::from([("mtime".into(), "1700000000".into())]),
        )
        .await
        .unwrap();
    let captured = task.join().unwrap();
    assert_eq!(captured.method, "PUT");
    assert_eq!(captured.body, b"payload");
    assert_eq!(captured.headers["x-amz-meta-mtime"], "1700000000");

    let (store, task) = server(
        200,
        &[("ETag", "\"head\""), ("x-amz-meta-custom", "escaped%25")],
        b"",
        Some(7),
    );
    let object = store.head("new").await.unwrap();
    assert_eq!(object.size, 7);
    assert_eq!(object.etag, "\"head\"");
    assert_eq!(object.metadata["custom"], "escaped%25");
    assert_eq!(task.join().unwrap().method, "HEAD");
}

fn retried_put_server(size: usize) -> (S3, JoinHandle<Vec<Captured>>) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let store = retrying_backend(format!("http://{}", server.server_addr()), 2);
    let task = std::thread::spawn(move || {
        let mut puts = Vec::new();
        loop {
            let mut request = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .expect("filesystem did not finish its checked upload");
            match request.method().as_str() {
                "PUT" => {
                    puts.push(capture(&mut request));
                    let response = if puts.len() == 1 {
                        Response::from_string("<Error><Code>ServiceUnavailable</Code></Error>")
                            .with_status_code(503)
                    } else {
                        Response::from_data(Vec::<u8>::new())
                            .with_header(Header::from_bytes("ETag", "\"committed\"").unwrap())
                    };
                    request.respond(response).unwrap();
                }
                "HEAD" if puts.len() == 2 => {
                    assert_eq!(request.url(), "/bucket/prefix/new");
                    request
                        .respond(
                            Response::new(
                                StatusCode(200),
                                vec![Header::from_bytes("ETag", "\"committed\"").unwrap()],
                                Cursor::new(Vec::<u8>::new()),
                                Some(size),
                                None,
                            )
                            .with_chunked_threshold(usize::MAX),
                        )
                        .unwrap();
                    return puts;
                }
                "HEAD" => request.respond(Response::empty(404)).unwrap(),
                "GET" => request
                    .respond(Response::from_string(
                        "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                    ))
                    .unwrap(),
                method => panic!("unexpected request: {method}"),
            }
        }
    });
    (store, task)
}

#[tokio::test]
async fn contiguous_dirty_put_retries_exact_bytes_with_signed_checksum_headers() {
    // SHA-256 values independently calculated with Python hashlib.sha256.
    for (payload, sha256) in [
        (
            b"1".to_vec(),
            "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b",
        ),
        (
            b"123456789".to_vec(),
            "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225",
        ),
        (
            vec![0xa5; 1024 * 1024],
            "16c7f1d8a38b4b84560e558ab03b13c82e2ff374d87eaacb4df22f03604e7a4f",
        ),
    ] {
        let size = payload.len();
        let (store, task) = retried_put_server(size);
        let (fs, _directory) = filesystem(store).await;
        let node = fs
            .create(1, "new", libc::S_IFREG | 0o600, None, 0)
            .await
            .unwrap();
        fs.write(node.ino, 0, &payload).await.unwrap();
        fs.fsync(node.ino).await.unwrap();
        assert_eq!(node.attr().size, size as u64);
        let puts = task.join().unwrap();
        assert_eq!(puts.len(), 2);
        for put in puts {
            assert_eq!(put.url, "/bucket/prefix/new?x-id=PutObject");
            assert_eq!(put.headers["content-length"], size.to_string());
            assert_eq!(put.body, payload);
            let crc = base64::engine::general_purpose::STANDARD
                .encode(crc32fast::hash(&payload).to_be_bytes());
            if size == 9 {
                // The independent CRC-32/ISO-HDLC check vector is 0xcbf43926.
                assert_eq!(crc, "y/Q5Jg==");
            }
            assert_eq!(put.headers["x-amz-checksum-crc32"], crc);
            assert!(!put.headers.contains_key("x-amz-trailer"));
            assert!(!put.headers.contains_key("content-encoding"));
            assert!(put.headers["authorization"].starts_with("AWS4-HMAC-SHA256 "));
            assert!(put.headers["authorization"].contains(";x-amz-checksum-crc32;"));
            assert_eq!(put.headers["x-amz-content-sha256"], sha256);
        }
    }
}

fn listing_server(responses: Vec<(u16, Vec<u8>, bool)>) -> (S3, JoinHandle<Vec<Captured>>) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let task = std::thread::spawn(move || {
        responses
            .into_iter()
            .map(|(status, body, gzip)| {
                let mut request = server
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .expect("expected listing request");
                let mut captured = Captured {
                    method: request.method().to_string(),
                    url: request.url().into(),
                    headers: request
                        .headers()
                        .iter()
                        .map(|h| {
                            (
                                h.field.as_str().to_string().to_ascii_lowercase(),
                                h.value.as_str().to_owned(),
                            )
                        })
                        .collect(),
                    body: Vec::new(),
                };
                request.as_reader().read_to_end(&mut captured.body).unwrap();
                let mut response = Response::from_data(body)
                    .with_status_code(status)
                    .with_header(Header::from_bytes("Content-Type", "application/xml").unwrap());
                if gzip {
                    response = response
                        .with_header(Header::from_bytes("Content-Encoding", "gzip").unwrap());
                }
                request.respond(response).unwrap();
                captured
            })
            .collect()
    });
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "disposable-access",
            "disposable-secret",
            None,
            None,
            "test-only",
        ))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .retry_config(RetryConfig::standard().with_max_attempts(1))
        .build();
    (
        S3::new(Client::from_conf(config), "bucket".into(), "prefix".into()).unwrap(),
        task,
    )
}

#[tokio::test]
async fn standard_list_rejects_malformed_or_unconfined_pages_before_exposing_entries() {
    use geesefs_rs::config::ListType;
    for (contents, message) in [
        ("<Contents><Size>1</Size></Contents>", "listing missing key"),
        (
            "<Contents><Key>prefix/dir/a</Key><Size>-1</Size></Contents>",
            "listing invalid size",
        ),
        (
            "<Contents><Key>prefix/outside</Key><Size>1</Size></Contents>",
            "unordered/unconfined listing",
        ),
        (
            "<Contents><Key>prefix/dir/z</Key><Size>1</Size></Contents><Contents><Key>prefix/dir/a</Key><Size>1</Size></Contents>",
            "unordered/unconfined listing",
        ),
        ("<CommonPrefixes/>", "listing missing prefix"),
        (
            "<CommonPrefixes><Prefix>prefix/outside/</Prefix></CommonPrefixes>",
            "unconfined prefix",
        ),
        (
            "<CommonPrefixes><Prefix>prefix/dir/not-a-directory</Prefix></CommonPrefixes>",
            "unconfined prefix",
        ),
        (
            "<IsTruncated>true</IsTruncated>",
            "missing/repeated listing token",
        ),
    ] {
        let xml = format!("<ListBucketResult>{contents}</ListBucketResult>");
        let (store, task) = server(200, &[], xml.as_bytes(), None);
        let error = store
            .with_list_type(ListType::V1)
            .list("dir/", Some("/"), None)
            .await
            .unwrap_err();
        task.join().unwrap();
        assert!(
            matches!(error, Error::InvalidResponse(ref value) if value == message),
            "{contents}: {error:?}"
        );
    }
}

#[tokio::test]
async fn v1_prefix_only_pages_supply_their_last_key_as_a_marker_without_weakening_bounds() {
    use geesefs_rs::config::ListType;
    let first = b"<ListBucketResult><IsTruncated>true</IsTruncated><CommonPrefixes><Prefix>prefix/dir/a/</Prefix></CommonPrefixes></ListBucketResult>".to_vec();
    let second = b"<ListBucketResult><IsTruncated>false</IsTruncated><NextMarker>ignored-after-final-page</NextMarker><Contents><Key>prefix/dir/z</Key><Size>7</Size></Contents></ListBucketResult>".to_vec();
    let (store, task) = listing_server(vec![(200, first, false), (200, second, false)]);
    let store = store.with_list_type(ListType::V1);
    let page = store.list("dir/", Some("/"), None).await.unwrap();
    assert!(page.objects.is_empty());
    assert_eq!(page.common_prefixes, ["dir/a/"]);
    assert_eq!(page.next_token.as_deref(), Some("prefix/dir/a/"));
    let last = store
        .list("dir/", Some("/"), page.next_token.as_deref())
        .await
        .unwrap();
    assert_eq!((&*last.objects[0].key, last.objects[0].size), ("dir/z", 7));
    assert_eq!(last.next_token, None);
    let requests = task.join().unwrap();
    let query: BTreeMap<String, String> =
        reqwest::Url::parse(&format!("http://localhost{}", requests[1].url))
            .unwrap()
            .query_pairs()
            .into_owned()
            .collect();
    assert_eq!(query["marker"], "prefix/dir/a/");
}

#[tokio::test]
async fn standard_list_accepts_the_1000_entry_boundary_and_rejects_one_more() {
    use geesefs_rs::config::ListType;
    for mode in [ListType::V1, ListType::V2] {
        for count in [1000, 1001] {
            let contents: String = (0..count)
                .map(|number| {
                    format!(
                        "<CommonPrefixes><Prefix>prefix/dir/{number:04}/</Prefix></CommonPrefixes>"
                    )
                })
                .collect();
            let xml = format!(
                "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
            );
            let (store, task) = server(200, &[], xml.as_bytes(), None);
            let result = store
                .with_list_type(mode)
                .list("dir/", Some("/"), None)
                .await;
            task.join().unwrap();
            if count == 1000 {
                let page = result.unwrap();
                assert_eq!(page.common_prefixes.len(), 1000);
                assert_eq!(page.common_prefixes.first().unwrap(), "dir/0000/");
                assert_eq!(page.common_prefixes.last().unwrap(), "dir/0999/");
            } else {
                assert!(
                    matches!(result, Err(Error::InvalidResponse(ref value)) if value == "listing entry limit")
                );
            }
        }
    }
}

#[tokio::test]
async fn list_metrics_follow_filesystem_intent_across_flat_and_delimited_pages_and_cache_hits() {
    use geesefs_rs::{config::ListType, filesystem::Filesystem};
    let page = |name: &str, truncated: bool| {
        let next = if truncated {
            "<NextContinuationToken>private-cursor</NextContinuationToken>"
        } else {
            ""
        };
        let xml = format!(
            "<ListBucketResult><IsTruncated>{truncated}</IsTruncated>{next}\
             <Contents><Key>prefix/debian/{name}</Key><Size>1</Size><ETag>v1</ETag></Contents>\
             </ListBucketResult>"
        );
        (200, xml.into_bytes(), false)
    };
    let (store, task) = listing_server(vec![
        (
            200,
            b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>".to_vec(),
            false,
        ),
        (404, vec![], false), // HEAD debian
        page("a", false),     // implicit directory
        page("a", false),     // lookup of a preloads its parent
        page("a", true),      // incomplete flat scan, so start a delimiter scan
        page("a", true),
        page("b", false),
    ]);
    let mut config = support::MemoryStore::config(32);
    config.list_type = Some(ListType::Extended);
    config.no_dir_object = true;
    config.metrics_listen = Some("127.0.0.1:0".parse().unwrap());
    let store = store.with_options(&config).unwrap();
    let fs = Filesystem::new(config, std::sync::Arc::new(store)).unwrap();
    let dir = fs.lookup(1, "debian").await.unwrap();
    for _ in 0..2 {
        assert_eq!(fs.lookup(dir.ino, "a").await.unwrap().attr().size, 1);
        let entries = fs.directory_chunk(dir.ino, "", 10).await.unwrap();
        assert_eq!(
            entries.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
    }
    let wire = task.join().unwrap();
    assert_eq!(wire.iter().filter(|r| r.method == "GET").count(), 6);
    assert_eq!(wire[1].method, "HEAD");
    assert!(wire[4].url.contains("start-after=prefix%2Fdebian"));
    assert!(!wire[4].url.contains("delimiter="));
    assert!(wire[5].url.contains("delimiter="));
    assert!(wire[6].url.contains("continuation-token=private-cursor"));
    for (repo, reason) in [
        ("root", "lookup_parent_preload"),
        ("debian", "implicit_directory_probe"),
        ("debian", "lookup_parent_preload"),
        ("debian", "flat_subtree"),
        ("debian", "delimiter_page"),
        ("debian", "pagination"),
    ] {
        let name =
            format!("geesefs_s3_list_requests_total{{repository=\"{repo}\",reason=\"{reason}\"}}");
        assert_eq!(observation(&fs, &name), 1.);
    }
    assert_eq!(
        observation(
            &fs,
            "geesefs_s3_attempts_total{operation=\"list\",transport=\"extension\"}"
        ),
        6.
    );
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("private-cursor"));
    assert!(!text.contains("prefix/debian"));
}

#[tokio::test]
async fn list_metrics_bound_unknown_repositories_and_separate_concurrent_sdk_pages() {
    let ok = (200, b"<ListBucketResult/>".to_vec(), false);
    let (store, task) = listing_server(vec![ok; 7]);
    let (store, fs) = observed_backend(store);
    tokio::try_join!(
        store.list("rockylinux/9/", None, None),
        store.list("private-repository/ubuntu/", None, None),
        store.list("ubuntu-private/", None, None),
        store.list("mirrors/CPAN/authors/", None, None),
        store.list("deepin/dists/", None, None),
        store.list("mirrors/nodejs.org/dist/", None, None),
        store.list("pypi/web/packages/", None, None),
    )
    .unwrap();
    assert_eq!(task.join().unwrap().len(), 7);
    for (repo, expected) in [
        ("rockylinux", 1.),
        ("cpan", 1.),
        ("deepin", 1.),
        ("nodejs.org", 1.),
        ("pypi", 1.),
        ("other", 2.),
    ] {
        let name =
            format!("geesefs_s3_list_attempts_total{{repository=\"{repo}\",reason=\"other\"}}");
        assert_eq!(observation(&fs, &name), expected);
    }
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("private-repository"));
    assert!(!text.contains("ubuntu"));
}

#[tokio::test]
async fn list_metrics_count_wire_attempts_but_only_one_logical_page_across_retries_and_fallback() {
    use geesefs_rs::config::ListType;
    let (store, task) = listing_server(vec![
        (503, b"<Error><Code>SlowDown</Code></Error>".to_vec(), false),
        (
            501,
            b"<Error><Code>NotImplemented</Code></Error>".to_vec(),
            false,
        ),
        (200, b"<ListBucketResult/>".to_vec(), false),
    ]);
    let (store, fs) = observed_backend(store);
    let store = store.with_list_type(ListType::Extended);
    assert!(store.list("../invalid", None, None).await.is_err());
    store
        .list("mirrors/Ubuntu/private-name/", Some("/"), None)
        .await
        .unwrap();
    let wire = task.join().unwrap();
    assert_eq!(wire.len(), 3);
    assert!(wire[..2].iter().all(|r| r.url.contains("list-type=ext-v1")));
    assert!(!wire[2].url.contains("list-type="));
    for (metric, expected) in [("requests", 1.), ("attempts", 3.)] {
        let name =
            format!("geesefs_s3_list_{metric}_total{{repository=\"ubuntu\",reason=\"other\"}}");
        assert_eq!(observation(&fs, &name), expected);
    }
    assert_eq!(
        observation(
            &fs,
            "geesefs_s3_retries_total{operation=\"list\",transport=\"extension\"}"
        ),
        1.
    );
    let text = geesefs_rs::metrics::render(&fs).unwrap();
    assert!(!text.contains("private-name"));
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with("geesefs_s3_list_"))
            .count(),
        2
    );
}

#[tokio::test]
async fn extension_uses_sdk_signed_query_and_only_exact_unsupported_fallback() {
    use geesefs_rs::config::ListType;
    let standard=b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/a</Key><Size>1</Size><ETag>\"a\"</ETag></Contents></ListBucketResult>".to_vec();
    let (store, task) = listing_server(vec![
        (
            501,
            b"<Error><Code>NotImplemented</Code></Error>".to_vec(),
            false,
        ),
        (200, standard, false),
    ]);
    let page = store
        .with_list_type(ListType::Extended)
        .list("", Some("/"), None)
        .await
        .unwrap();
    assert_eq!(page.objects[0].key, "a");
    assert!(page.objects[0].metadata.is_none());
    let requests = task.join().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].url.starts_with("/bucket?"));
    assert!(requests[0].url.contains("list-type=ext-v1"));
    assert!(requests[0].url.contains("X-Amz-Signature="));
    assert!(!requests[1].url.contains("list-type="));
    let (store, task) = listing_server(vec![(
        403,
        b"<Error><Code>AccessDenied</Code></Error>".to_vec(),
        false,
    )]);
    let error = store
        .with_list_type(ListType::Extended)
        .list("", Some("/"), None)
        .await
        .unwrap_err();
    assert!(matches!(error,Error::Backend{code,..}if code=="AccessDenied"));
    assert_eq!(task.join().unwrap().len(), 1);
}

#[tokio::test]
async fn extension_gzip_integrity_and_authoritative_empty_metadata() {
    use geesefs_rs::config::ListType;
    use std::io::Write;
    let xml=b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/a</Key><Size>0</Size></Contents></ListBucketResult>";
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(xml).unwrap();
    let bytes = encoder.finish().unwrap();
    let (store, task) = listing_server(vec![(200, bytes.clone(), true)]);
    let page = store
        .with_list_type(ListType::Extended)
        .list("", None, None)
        .await
        .unwrap();
    assert_eq!(page.objects[0].metadata, Some(BTreeMap::new()));
    assert!(task.join().unwrap()[0].headers["accept-encoding"].contains("gzip"));
    let mut corrupt = bytes;
    let length = corrupt.len();
    corrupt[length - 8] ^= 1;
    let (store, task) = listing_server(vec![(200, corrupt, true)]);
    assert!(
        store
            .with_list_type(ListType::Extended)
            .list("", None, None)
            .await
            .is_err()
    );
    task.join().unwrap();
}
