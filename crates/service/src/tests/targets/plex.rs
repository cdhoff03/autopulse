use crate::settings::targets::plex::{Plex, PlexOutcome};
use autopulse_database::models::{FoundStatus, ProcessStatus, ScanEvent};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const LIBRARIES: &str = "GET /plex/library/sections";
const SCAN: &str = "GET /plex/library/sections/1/refresh?path=%2Fmedia%2FShow";
const TRASH: &str = "PUT /plex/library/sections/1/emptyTrash";

fn libraries(refreshing: Value) -> Value {
    json!({"MediaContainer": {"Directory": [
        {"title": "TV", "key": "1", "type": "show", "refreshing": refreshing, "scannedAt": 100,
         "Location": [{"path": "/media"}]},
        {"title": "Movies", "key": "2", "type": "movie", "refreshing": false, "scannedAt": 100,
         "Location": [{"path": "/other"}]}
    ]}})
}

fn scanned_libraries() -> Value {
    let mut result = libraries(json!(false));
    for library in result["MediaContainer"]["Directory"]
        .as_array_mut()
        .unwrap()
    {
        library["scannedAt"] = json!(101);
    }
    result
}

fn event(id: &str) -> ScanEvent {
    let now = chrono::Utc::now().naive_utc();
    ScanEvent {
        id: id.to_string(),
        event_source: "sonarr".to_string(),
        event_timestamp: now,
        file_path: format!("/downloads/Show/{id}.mkv"),
        event_kind: "unknown".to_string(),
        intent_revision: 0,
        file_hash: None,
        process_status: ProcessStatus::Pending.into(),
        found_status: FoundStatus::Found.into(),
        failed_times: 0,
        next_retry_at: None,
        targets_hit: String::new(),
        found_at: Some(now),
        processed_at: None,
        created_at: now,
        updated_at: now,
        can_process: now,
    }
}

async fn process(
    empty_trash: Option<bool>,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
) -> Vec<String> {
    process_with_optional_responses(empty_trash, events, responses, false).await
}

async fn process_with_optional_responses(
    empty_trash: Option<bool>,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
    allow_unused: bool,
) -> Vec<String> {
    let mut extra = json!({});
    if let Some(enabled) = empty_trash {
        extra["empty_trash"] = json!(enabled);
    }
    process_with_config(extra, events, responses, allow_unused).await
}

async fn process_with_config(
    extra: Value,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
    allow_unused: bool,
) -> Vec<String> {
    outcome_with_config(extra, events, responses, allow_unused)
        .await
        .succeeded
}

async fn outcome_with_config(
    extra: Value,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
    allow_unused: bool,
) -> PlexOutcome {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/plex/", listener.local_addr().unwrap());
    let expected = responses
        .iter()
        .map(|(r, _, _)| r.to_string())
        .collect::<Vec<_>>();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&requests);
    let server = tokio::spawn(async move {
        for (_, status, body) in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = Vec::new();
            loop {
                let mut chunk = [0; 1024];
                let count = stream.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                buffer.extend_from_slice(&chunk[..count]);
                if buffer.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8(buffer).unwrap();
            assert!(request
                .to_ascii_lowercase()
                .contains("x-plex-token: test-token\r\n"));
            assert!(request.to_ascii_lowercase().contains("x-test: custom\r\n"));
            received.lock().unwrap().push(
                request
                    .lines()
                    .next()
                    .unwrap()
                    .strip_suffix(" HTTP/1.1")
                    .unwrap()
                    .to_string(),
            );
            let body = body.to_string();
            stream.write_all(format!(
                "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ).as_bytes()).await.unwrap();
        }
    });

    let mut config = json!({
        "url": url, "token": "test-token",
        "rewrite": {"from": "/downloads", "to": "/media"},
        "request": {"timeout": 1, "headers": {"X-Test": "custom"}}
    });
    for (key, value) in extra.as_object().unwrap() {
        config[key] = value.clone();
    }
    let plex: Plex = serde_json::from_value(config).unwrap();
    let result = plex.process_outcome(events).await.unwrap();
    server.abort();
    let requests = requests.lock().unwrap();
    if allow_unused {
        assert!(expected.starts_with(&requests));
    } else {
        assert_eq!(*requests, expected);
    }
    result
}

#[tokio::test]
async fn empty_trash_is_opt_in() {
    for enabled in [None, Some(false)] {
        let ev = event("one");
        assert_eq!(
            process(
                enabled,
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (SCAN, 200, json!({})),
                ]
            )
            .await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn empties_only_scanned_library_once_after_batch_finishes_scanning() {
    let first = event("one");
    let second = event("two");
    let mut result = process(
        Some(true),
        &[&first, &second],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(true))),
            (LIBRARIES, 200, libraries(json!(false))),
            (TRASH, 200, json!({})),
        ],
    )
    .await;
    result.sort();
    assert_eq!(result, vec!["one", "two"]);
}

#[tokio::test]
async fn cleanup_failure_leaves_all_affected_events_retryable() {
    let first = event("one");
    let second = event("two");
    assert!(process(
        Some(true),
        &[&first, &second],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, scanned_libraries()),
            (TRASH, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn waits_for_queued_scan_to_start_before_emptying_trash() {
    let ev = event("one");
    assert_eq!(
        process(
            Some(true),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (LIBRARIES, 200, libraries(json!(true))),
                (LIBRARIES, 200, scanned_libraries()),
                (TRASH, 200, json!({})),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn recognizes_scan_that_finishes_between_polls() {
    let ev = event("one");
    assert_eq!(
        process(
            Some(true),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, scanned_libraries()),
                (TRASH, 200, json!({})),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn undetected_scan_skips_cleanup_without_retrying() {
    let ev = event("one");
    let mut responses = vec![
        (LIBRARIES, 200, libraries(json!(false))),
        (SCAN, 200, json!({})),
    ];
    responses.extend((0..6).map(|_| (LIBRARIES, 200, libraries(json!(false)))));

    assert_eq!(
        process_with_optional_responses(Some(true), &[&ev], responses, true).await,
        vec!["one"]
    );
}

#[tokio::test]
async fn failed_scan_prevents_library_cleanup() {
    let ev = event("one");
    assert!(process(
        Some(true),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn partially_failed_batch_does_not_empty_library_trash() {
    let first = event("one");
    let second = event("two");
    assert!(process(
        Some(true),
        &[&first, &second],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SCAN, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn unknown_scan_status_prevents_cleanup_and_success() {
    let mut missing_status = libraries(json!(false));
    missing_status["MediaContainer"]["Directory"][0]
        .as_object_mut()
        .unwrap()
        .remove("refreshing");
    for (status, body) in [
        (500, json!({})),
        (200, json!({"MediaContainer": {"Directory": []}})),
        (200, libraries(Value::Null)),
        (200, missing_status),
    ] {
        let ev = event("one");
        assert!(process(
            Some(true),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (LIBRARIES, status, body),
            ]
        )
        .await
        .is_empty());
    }
}

#[tokio::test]
async fn scan_failure_only_blocks_cleanup_for_its_own_library() {
    let first = event("one");
    let mut second = event("two");
    second.file_path = "/other/Movie/two.mkv".into();
    assert_eq!(
        process(
            Some(true),
            &[&first, &second],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 500, json!({})),
                (
                    "GET /plex/library/sections/2/refresh?path=%2Fother%2FMovie",
                    200,
                    json!({})
                ),
                (LIBRARIES, 200, scanned_libraries()),
                ("PUT /plex/library/sections/2/emptyTrash", 200, json!({})),
            ]
        )
        .await,
        vec!["two"]
    );
}

#[tokio::test]
async fn unmatched_path_does_not_empty_trash() {
    let mut ev = event("one");
    ev.file_path = "/unmatched/one.mkv".into();
    assert!(process(
        Some(true),
        &[&ev],
        vec![(LIBRARIES, 200, libraries(json!(false))),]
    )
    .await
    .is_empty());
}

const SEARCH: &str = "GET /plex/library/search?includeCollections=1&includeExternalMedia=1&searchTypes=movies%2Cpeople%2Ctv&limit=100&query=Show";
const REFRESH_ITEM: &str = "PUT /plex/library/metadata/5/refresh";

/// Section `file` lookup (last path component) in the given section.
fn section_lookup(section: &str, item_type: &str, path: &str) -> &'static str {
    let name = path.rsplit('/').next().unwrap();
    let mut url = reqwest::Url::parse("http://plex/").unwrap();
    url.query_pairs_mut()
        .append_pair("type", item_type)
        .append_pair("file", name);
    let query = url.query().unwrap();
    Box::leak(format!("GET /plex/library/sections/{section}/all?{query}").into_boxed_str())
}

/// Section `file` lookup for a path in the TV (show) library.
fn lookup(path: &str) -> &'static str {
    section_lookup("1", "4", path)
}

fn kind_event(id: &str, kind: &str) -> ScanEvent {
    let mut ev = event(id);
    ev.event_kind = kind.to_string();
    ev
}

fn verify(timeout: u64, interval: u64) -> Value {
    json!({"verify": {"enabled": true, "timeout": timeout, "interval": interval}})
}

fn part_metadata(file: &str, deleted_at: Option<i64>, size: Option<i64>) -> Value {
    let mut part = json!({"key": "/library/parts/1/file.mkv", "file": file});
    if let Some(size) = size {
        part["size"] = json!(size);
    }
    let mut metadata = json!({"key": "/library/metadata/5", "type": "episode",
        "Media": [{"Part": [part]}]});
    if let Some(deleted_at) = deleted_at {
        metadata["deletedAt"] = json!(deleted_at);
    }
    metadata
}

/// Section listing response with one item listing `file`.
fn listed(file: &str) -> Value {
    json!({"MediaContainer": {"Metadata": [part_metadata(file, None, None)]}})
}

fn listed_sized(file: &str, size: i64) -> Value {
    json!({"MediaContainer": {"Metadata": [part_metadata(file, None, Some(size))]}})
}

fn trashed(file: &str) -> Value {
    json!({"MediaContainer": {"Metadata": [part_metadata(file, Some(1_796_000_000), None)]}})
}

fn none_listed() -> Value {
    json!({"MediaContainer": {"size": 0}})
}

fn movie(file: &str) -> Value {
    json!({"MediaContainer": {"SearchResult": [{"Metadata": part_metadata(file, None, None)}]}})
}

const ONE: &str = "/media/Show/one.mkv";

async fn verified(
    extra: Value,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
) -> Vec<String> {
    let mut result = process_with_config(extra, events, responses, false).await;
    result.sort();
    result
}

#[tokio::test]
async fn verified_add_succeeds_once_plex_lists_the_exact_part() {
    let ev = kind_event("one", "add");
    assert_eq!(
        verified(
            verify(5, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, listed(ONE)),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn dropped_scan_leaves_verified_add_retryable() {
    // Plex answered 200 to the refresh but never added the file. The `file` filter
    // is a substring match: a longer path that contains ours does not count.
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed("/media/Show/one.mkv.old")),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn does_not_look_up_while_the_section_is_still_updating() {
    let ev = kind_event("one", "add");
    assert_eq!(
        verified(
            verify(1, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                // Final round checks regardless of the section status.
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn verified_remove_fails_while_plex_still_lists_the_old_part() {
    let ev = kind_event("one", "remove");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed(ONE)),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed(ONE)),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn verified_remove_succeeds_when_no_live_part_remains() {
    for body in [
        none_listed(),
        trashed(ONE),
        // Substring hit on another file is not the removed path.
        listed("/media/Show/one.mkv.old"),
    ] {
        let ev = kind_event("one", "remove");
        assert_eq!(
            verified(
                verify(0, 1),
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (lookup(ONE), 200, listed(ONE)),
                    (SCAN, 200, json!({})),
                    (LIBRARIES, 200, libraries(json!(false))),
                    (lookup(ONE), 200, body),
                ]
            )
            .await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn removed_directory_with_a_dotted_name_covers_parts_under_it() {
    // `Mr. Robot` looks like a file; the remove must still cover its episodes.
    let dir = "/media/Show/Mr. Robot";
    let episode = "/media/Show/Mr. Robot/Season 1/e1.mkv";
    for (body, expected) in [
        (listed(episode), vec![]),
        (none_listed(), vec!["one".to_string()]),
    ] {
        let mut ev = kind_event("one", "remove");
        ev.file_path = "/downloads/Show/Mr. Robot".to_string();
        assert_eq!(
            verified(
                verify(0, 1),
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (lookup(dir), 200, listed(episode)),
                    (SCAN, 200, json!({})),
                    (LIBRARIES, 200, libraries(json!(false))),
                    (lookup(dir), 200, body),
                ]
            )
            .await,
            expected
        );
    }
}

#[tokio::test]
async fn same_path_upgrade_waits_for_plex_to_rescan() {
    // Unchanged size and no observed library update: Plex has not rescanned yet.
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed_sized(ONE, 1)),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed_sized(ONE, 1)),
        ]
    )
    .await
    .is_empty());

    // Changed size, a refreshing poll, or an advanced scannedAt (a short scan that
    // started and finished between polls) all show Plex rescanned.
    for (status, size) in [
        (libraries(json!(false)), 2),
        (libraries(json!(true)), 1),
        (scanned_libraries(), 1),
    ] {
        let refreshing = status["MediaContainer"]["Directory"][0]["refreshing"] == json!(true);
        let mut responses = vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed_sized(ONE, 1)),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, status),
        ];
        if refreshing {
            responses.push((LIBRARIES, 200, libraries(json!(false))));
        }
        responses.push((lookup(ONE), 200, listed_sized(ONE, size)));

        let ev = kind_event("one", "add");
        assert_eq!(
            verified(verify(u64::from(refreshing), 1), &[&ev], responses).await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn same_path_upgrade_does_not_count_a_scan_that_is_still_running() {
    // Final round: Plex is still refreshing the section, so the unchanged part has
    // not necessarily been re-read. A failed status read gives no scan signal either.
    for status in [
        (LIBRARIES, 200, libraries(json!(true))),
        (LIBRARIES, 500, json!({})),
    ] {
        let ev = kind_event("one", "add");
        assert!(verified(
            verify(0, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, listed_sized(ONE, 1)),
                (SCAN, 200, json!({})),
                status,
                (lookup(ONE), 200, listed_sized(ONE, 1)),
            ]
        )
        .await
        .is_empty());
    }
}

#[tokio::test]
async fn upgrade_batch_settles_each_event_independently() {
    let old = "/media/Show/old.mkv";
    let new = "/media/Show/new.mkv";
    let removed = kind_event("old", "remove");
    let added = kind_event("new", "add");
    assert_eq!(
        verified(
            verify(0, 1),
            &[&removed, &added],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(old), 200, listed(old)),
                (SCAN, 200, json!({})),
                (lookup(new), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                // Plex replaced the part: old path gone, new path listed.
                (lookup(old), 200, none_listed()),
                (lookup(new), 200, listed(new)),
            ]
        )
        .await,
        vec!["new", "old"]
    );
}

#[tokio::test]
async fn verified_add_refreshes_the_item_after_verification() {
    let ev = kind_event("one", "add");
    let mut extra = verify(0, 1);
    extra["refresh"] = json!(true);
    assert_eq!(
        verified(
            extra,
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, listed(ONE)),
                (REFRESH_ITEM, 200, json!({})),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn refresh_failure_after_verification_fails_the_event() {
    let ev = kind_event("one", "add");
    let mut extra = verify(0, 1);
    extra["refresh"] = json!(true);
    assert!(verified(
        extra,
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed(ONE)),
            (REFRESH_ITEM, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn unknown_intent_and_disabled_verification_stay_scan_only() {
    for (extra, kind) in [
        (verify(0, 1), "unknown"),
        (json!({}), "add"),
        (json!({}), "remove"),
    ] {
        let ev = kind_event("one", kind);
        assert_eq!(
            verified(
                extra,
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (SCAN, 200, json!({})),
                ]
            )
            .await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn scan_only_events_keep_the_legacy_refresh_order() {
    // Verify off; verify on with unknown intent; verify on in a library type
    // without an item listing to look the path up in.
    let mut unverifiable = libraries(json!(false));
    unverifiable["MediaContainer"]["Directory"][0]["type"] = json!("artist");
    for (mut extra, kind, libs) in [
        (json!({}), "add", libraries(json!(false))),
        (verify(0, 1), "unknown", libraries(json!(false))),
        (verify(0, 1), "add", unverifiable),
    ] {
        extra["refresh"] = json!(true);
        let ev = kind_event("one", kind);
        assert_eq!(
            verified(
                extra,
                &[&ev],
                vec![
                    (LIBRARIES, 200, libs),
                    (SCAN, 200, json!({})),
                    (SEARCH, 200, movie(ONE)),
                    // Absolute keys keep the configured base path.
                    (REFRESH_ITEM, 200, json!({})),
                ]
            )
            .await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn failed_scan_is_not_verified() {
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
            (SCAN, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn lookup_errors_fail_verification() {
    // Before the scan: the path is still scanned, but the event retries.
    let ev = kind_event("one", "remove");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 500, json!({})),
            (SCAN, 200, json!({})),
        ]
    )
    .await
    .is_empty());

    // After the scan: an error never counts as "removed".
    let ev = kind_event("one", "remove");
    assert!(verified(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, listed(ONE)),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 404, json!({})),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn library_status_errors_do_not_stop_verification() {
    let ev = kind_event("one", "add");
    assert_eq!(
        verified(
            verify(0, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 500, json!({})),
                (lookup(ONE), 200, listed(ONE)),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn zero_interval_still_waits_between_checks() {
    let ev = kind_event("one", "add");
    let started = std::time::Instant::now();
    assert!(verified(
        verify(1, 0),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
            (LIBRARIES, 200, libraries(json!(false))),
            (lookup(ONE), 200, none_listed()),
        ]
    )
    .await
    .is_empty());
    assert!(started.elapsed() >= std::time::Duration::from_millis(900));
}

#[tokio::test]
async fn verified_remove_after_empty_trash() {
    let ev = kind_event("one", "remove");
    let mut extra = verify(0, 1);
    extra["empty_trash"] = json!(true);
    assert_eq!(
        verified(
            extra,
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, scanned_libraries()),
                (TRASH, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn scan_signals_from_an_already_busy_library_do_not_verify_same_path_upgrades() {
    // The section was updating before our scan: that scan may have dropped ours, so
    // its refreshing flag and scannedAt bump say nothing about our file.
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(1, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(true))),
            (lookup(ONE), 200, listed_sized(ONE, 1)),
            (SCAN, 200, json!({})),
            (LIBRARIES, 200, libraries(json!(true))),
            (LIBRARIES, 200, scanned_libraries()),
            (lookup(ONE), 200, listed_sized(ONE, 1)),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn movie_libraries_are_looked_up_by_movie_type() {
    let path = "/other/Film (2020)/Film (2020).mkv";
    let mut ev = kind_event("one", "add");
    ev.file_path = path.to_string();
    let scan = "GET /plex/library/sections/2/refresh?path=%2Fother%2FFilm+%282020%29";
    assert_eq!(
        process_with_config(
            json!({"rewrite": null, "verify": {"enabled": true, "timeout": 0, "interval": 1}}),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (section_lookup("2", "1", path), 200, none_listed()),
                (scan, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (section_lookup("2", "1", path), 200, listed(path)),
            ],
            false,
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn a_matching_library_without_item_listing_makes_the_path_unverifiable() {
    // A nested music library under the TV location: the remove keeps the
    // scan-only behaviour instead of trusting the broader show library.
    let mut libs = libraries(json!(false));
    libs["MediaContainer"]["Directory"]
        .as_array_mut()
        .unwrap()
        .push(
            json!({"title": "Music", "key": "3", "type": "artist", "refreshing": false,
            "scannedAt": 100, "Location": [{"path": "/media/Show"}]}),
        );
    let ev = kind_event("one", "remove");
    let music_scan = "GET /plex/library/sections/3/refresh?path=%2Fmedia%2FShow";
    let result = process_with_config(
        verify(0, 1),
        &[&ev],
        vec![
            (LIBRARIES, 200, libs),
            // Both libraries match and are scanned; neither is looked up.
            (music_scan, 200, json!({})),
            (SCAN, 200, json!({})),
        ],
        false,
    )
    .await;
    assert_eq!(result, vec!["one"]);
}

#[tokio::test]
async fn verified_remove_scans_the_show_folder_whose_parent_still_exists() {
    // Sonarr deleted the last episode and the show folder with it. A scan of the
    // season folder fails in Plex ("Failed to create parent iterator"), so the
    // remove scans the top-level folder under the library location instead.
    let episode = "/media/Show/Season 01/one.mkv";
    let mut ev = kind_event("one", "remove");
    ev.file_path = "/downloads/Show/Season 01/one.mkv".to_string();
    assert_eq!(
        verified(
            verify(0, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(episode), 200, listed(episode)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(episode), 200, none_listed()),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn only_removes_widen_the_scan_with_or_without_verification() {
    let season_scan = "GET /plex/library/sections/1/refresh?path=%2Fmedia%2FShow%2FSeason+01";
    for (kind, scan) in [
        ("remove", SCAN),
        ("unknown", season_scan),
        ("add", season_scan),
    ] {
        let mut ev = kind_event("one", kind);
        ev.file_path = "/downloads/Show/Season 01/one.mkv".to_string();
        assert_eq!(
            process_with_config(
                json!({}),
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (scan, 200, json!({}))
                ],
                false,
            )
            .await,
            vec!["one"],
            "{kind}"
        );
    }
    // Verified adds keep scanning the file's own directory.
    let episode = "/media/Show/Season 01/one.mkv";
    let mut ev = kind_event("one", "add");
    ev.file_path = "/downloads/Show/Season 01/one.mkv".to_string();
    assert_eq!(
        verified(
            verify(0, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(episode), 200, none_listed()),
                (season_scan, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(episode), 200, listed(episode)),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn sibling_removes_in_one_batch_share_the_show_folder_scan() {
    let mut first = kind_event("one", "remove");
    first.file_path = "/downloads/Show/Season 01/one.mkv".to_string();
    let mut second = kind_event("two", "remove");
    second.file_path = "/downloads/Show/Season 02/two.mkv".to_string();
    let mut result = process_with_config(
        json!({}),
        &[&first, &second],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
        ],
        false,
    )
    .await;
    result.sort();
    assert_eq!(result, vec!["one", "two"]);
}

#[tokio::test]
async fn a_failed_remove_scan_is_retried_for_the_next_sibling() {
    let mut first = kind_event("one", "remove");
    first.file_path = "/downloads/Show/Season 01/one.mkv".to_string();
    let mut second = kind_event("two", "remove");
    second.file_path = "/downloads/Show/Season 02/two.mkv".to_string();
    let result = process_with_config(
        json!({}),
        &[&first, &second],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 500, json!({})),
            (SCAN, 200, json!({})),
        ],
        false,
    )
    .await;
    assert_eq!(result, vec!["two"]);
}

#[tokio::test]
async fn deleting_a_dotted_series_folder_scans_only_that_folder() {
    // SeriesDelete sends the bare series folder; `Mr. Robot` must not read as a
    // file and trigger a scan of the whole library location.
    let scan = "GET /plex/library/sections/1/refresh?path=%2Fmedia%2FMr.+Robot";
    let mut ev = kind_event("one", "remove");
    ev.file_path = "/downloads/Mr. Robot".to_string();
    assert_eq!(
        process_with_config(
            json!({}),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (scan, 200, json!({}))
            ],
            false,
        )
        .await,
        vec!["one"]
    );
}

/// Verification with deferral while a library is busy refreshing.
fn busy_verify(timeout: u64, busy_timeout: u64) -> Value {
    json!({"verify": {"enabled": true, "timeout": timeout, "interval": 1,
        "busy_timeout": busy_timeout, "busy_interval": 60}})
}

async fn outcome(
    extra: Value,
    events: &[&ScanEvent],
    responses: Vec<(&'static str, u16, Value)>,
) -> (Vec<String>, Vec<String>) {
    let result = outcome_with_config(extra, events, responses, false).await;
    let (mut succeeded, mut deferred) = (result.succeeded, result.deferred);
    succeeded.sort();
    deferred.sort();
    (succeeded, deferred)
}

#[tokio::test]
async fn long_refresh_defers_without_waiting_for_the_timeout() {
    // A full section refresh was already running before our scan (Plex ignores the
    // targeted scan meanwhile). One check, then defer instead of waiting 30s and
    // spending a retry.
    let ev = kind_event("one", "remove");
    let started = std::time::Instant::now();
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

#[tokio::test]
async fn long_refresh_still_succeeds_when_plex_already_reconciled() {
    let ev = kind_event("one", "remove");
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec!["one".to_string()], vec![])
    );
}

#[tokio::test]
async fn library_still_refreshing_at_the_timeout_defers() {
    // Idle before the scan, refreshing at the end of the attempt: not reconciled
    // yet, but Plex is still working, so no retry is spent.
    let ev = kind_event("one", "add");
    assert_eq!(
        outcome(
            busy_verify(0, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
}

#[tokio::test]
async fn idle_library_that_dropped_the_scan_is_a_failure_not_a_deferral() {
    let ev = kind_event("one", "add");
    assert_eq!(
        outcome(
            busy_verify(0, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec![])
    );
}

#[tokio::test]
async fn busy_library_fails_normally_without_busy_timeout_or_after_it() {
    let fresh = kind_event("one", "remove");
    let mut old = kind_event("one", "remove");
    old.created_at -= chrono::Duration::hours(2);
    for (extra, ev) in [(busy_verify(0, 0), &fresh), (busy_verify(0, 3600), &old)] {
        assert_eq!(
            outcome(
                extra,
                &[ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(true))),
                    (lookup(ONE), 200, listed(ONE)),
                    (SCAN, 200, json!({})),
                    (LIBRARIES, 200, libraries(json!(true))),
                    (lookup(ONE), 200, listed(ONE)),
                ]
            )
            .await,
            (vec![], vec![])
        );
    }
}

#[tokio::test]
async fn failed_scan_is_never_deferred() {
    let ev = kind_event("one", "remove");
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 500, json!({})),
            ]
        )
        .await,
        (vec![], vec![])
    );
}

#[tokio::test]
async fn lookup_error_on_a_busy_library_is_never_deferred() {
    let ev = kind_event("one", "remove");
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 500, json!({})),
            ]
        )
        .await,
        (vec![], vec![])
    );
}

#[tokio::test]
async fn busy_library_defers_trash_cleanup_instead_of_waiting_for_the_refresh() {
    // empty_trash would otherwise poll the busy section for 300s and then fail.
    let ev = kind_event("one", "remove");
    let mut extra = busy_verify(30, 3600);
    extra["empty_trash"] = json!(true);
    let started = std::time::Instant::now();
    assert_eq!(
        outcome(
            extra,
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[tokio::test]
async fn long_refresh_defers_an_unreconciled_add() {
    let ev = kind_event("one", "add");
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
}

#[tokio::test]
async fn long_refresh_defers_only_the_unreconciled_events_of_a_batch() {
    const TWO: &str = "/media/Show/two.mkv";
    let one = kind_event("one", "remove");
    let two = kind_event("two", "remove");
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&one, &two],
            vec![
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (lookup(TWO), 200, listed(TWO)),
                (LIBRARIES, 200, libraries(json!(true))),
                (lookup(ONE), 200, none_listed()),
                (lookup(TWO), 200, listed(TWO)),
            ]
        )
        .await,
        (vec!["one".to_string()], vec!["two".to_string()])
    );
}

/// TV (the event's library) idle; Movies refreshing. Plex scans one library at a
/// time, so the Movies refresh holds back the TV scan.
fn other_library_refreshing() -> Value {
    let mut result = libraries(json!(false));
    result["MediaContainer"]["Directory"][1]["refreshing"] = json!(true);
    result
}

#[tokio::test]
async fn long_refresh_of_another_library_defers_without_waiting() {
    let ev = kind_event("one", "add");
    let started = std::time::Instant::now();
    assert_eq!(
        outcome(
            busy_verify(30, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

#[tokio::test]
async fn another_library_refreshing_at_the_timeout_defers() {
    let ev = kind_event("one", "remove");
    assert_eq!(
        outcome(
            busy_verify(0, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, listed(ONE)),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
}

#[tokio::test]
async fn another_library_refreshing_still_fails_without_busy_timeout() {
    let ev = kind_event("one", "add");
    assert_eq!(
        outcome(
            busy_verify(0, 0),
            &[&ev],
            vec![
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec![])
    );
}

#[tokio::test]
async fn another_library_refreshing_defers_trash_cleanup() {
    // The cleanup would wait for a TV scan that Plex holds behind the Movies refresh.
    let ev = kind_event("one", "remove");
    let mut extra = busy_verify(30, 3600);
    extra["empty_trash"] = json!(true);
    let started = std::time::Instant::now();
    assert_eq!(
        outcome(
            extra,
            &[&ev],
            vec![
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
            ]
        )
        .await,
        (vec![], vec!["one".to_string()])
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[tokio::test]
async fn idle_library_event_still_reconciles_while_another_library_refreshes() {
    // Without deferral the event's own (idle) library is still polled as before.
    let ev = kind_event("one", "remove");
    assert_eq!(
        outcome(
            busy_verify(0, 0),
            &[&ev],
            vec![
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, listed(ONE)),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec!["one".to_string()], vec![])
    );
}

#[tokio::test]
async fn failed_status_read_does_not_defer() {
    // No library status after the scan: nothing proves Plex is busy, so the event
    // spends a retry instead of deferring.
    let ev = kind_event("one", "add");
    assert_eq!(
        outcome(
            busy_verify(0, 3600),
            &[&ev],
            vec![
                (LIBRARIES, 200, other_library_refreshing()),
                (lookup(ONE), 200, none_listed()),
                (SCAN, 200, json!({})),
                (LIBRARIES, 500, json!({})),
                (lookup(ONE), 200, none_listed()),
            ]
        )
        .await,
        (vec![], vec![])
    );
}
