use crate::settings::targets::{plex::Plex, TargetProcess};
use autopulse_database::models::{FoundStatus, ProcessStatus, ScanEvent};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const LIBRARIES: &str = "GET /plex/library/sections";
const SCAN: &str = "GET /plex/library/sections/1/refresh?path=%2Fmedia%2FShow";
const TRASH: &str = "PUT /plex/library/sections/1/emptyTrash";

fn libraries(refreshing: Value) -> Value {
    json!({"MediaContainer": {"Directory": [
        {"title": "TV", "key": "1", "refreshing": refreshing, "scannedAt": 100,
         "Location": [{"path": "/media"}]},
        {"title": "Movies", "key": "2", "refreshing": false, "scannedAt": 100,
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
    let result = plex.process(events).await.unwrap();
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
// Absolute Plex keys are joined onto the server root, dropping the URL base path.
const ALL_LEAVES: &str = "GET /library/metadata/10/allLeaves";

fn kind_event(id: &str, kind: &str) -> ScanEvent {
    let mut ev = event(id);
    ev.event_kind = kind.to_string();
    ev
}

fn verify(timeout: u64, interval: u64) -> Value {
    json!({"verify": {"enabled": true, "timeout": timeout, "interval": interval}})
}

fn movie(file: &str, deleted_at: Option<i64>) -> Value {
    let mut metadata = json!({"key": "/library/metadata/5", "type": "movie",
        "Media": [{"Part": [{"key": "/library/parts/1/file.mkv", "file": file}]}]});
    if let Some(deleted_at) = deleted_at {
        metadata["deletedAt"] = json!(deleted_at);
    }
    json!({"MediaContainer": {"SearchResult": [{"Metadata": metadata}]}})
}

fn no_results() -> Value {
    json!({"MediaContainer": {"SearchResult": []}})
}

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
            verify(5, 0),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(false))),
                (SEARCH, 200, no_results()),
                (LIBRARIES, 200, libraries(json!(false))),
                (SEARCH, 200, movie("/media/Show/one.mkv", None)),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn dropped_scan_leaves_verified_add_retryable() {
    // Plex answered 200 to the refresh but never added the file.
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 0),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SEARCH, 200, movie("/media/Show/one-old.mkv", None)),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn does_not_search_while_the_section_is_still_updating() {
    let ev = kind_event("one", "add");
    assert_eq!(
        verified(
            verify(1, 1),
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (LIBRARIES, 200, libraries(json!(true))),
                // Final round checks regardless of the section status.
                (SEARCH, 200, movie("/media/Show/one.mkv", None)),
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
        verify(0, 0),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SEARCH, 200, movie("/media/Show/one.mkv", None)),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn verified_remove_succeeds_when_no_live_part_remains() {
    for body in [
        no_results(),
        movie("/media/Show/one.mkv", Some(1_796_000_000)),
    ] {
        let ev = kind_event("one", "remove");
        assert_eq!(
            verified(
                verify(0, 0),
                &[&ev],
                vec![
                    (LIBRARIES, 200, libraries(json!(false))),
                    (SCAN, 200, json!({})),
                    (SEARCH, 200, body.clone()),
                    (SEARCH, 200, body),
                ]
            )
            .await,
            vec!["one"]
        );
    }
}

#[tokio::test]
async fn verified_remove_checks_show_episodes() {
    let ev = kind_event("one", "remove");
    let show = json!({"MediaContainer": {"SearchResult": [{"Metadata":
        {"key": "/library/metadata/10/children", "type": "show"}}]}});
    let episodes = json!({"MediaContainer": {"Metadata": [{"key": "/library/metadata/11",
        "type": "episode",
        "Media": [{"Part": [{"key": "/library/parts/2/file.mkv", "file": "/media/Show/one.mkv"}]}]}]}});
    assert!(verified(
        verify(0, 0),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SEARCH, 200, show),
            (ALL_LEAVES, 200, episodes),
        ]
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn upgrade_batch_settles_each_event_independently() {
    let removed = kind_event("old", "remove");
    let added = kind_event("new", "add");
    let old_scan = "GET /plex/library/sections/1/refresh?path=%2Fmedia%2FShow";
    assert_eq!(
        verified(
            verify(0, 0),
            &[&removed, &added],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (old_scan, 200, json!({})),
                (SCAN, 200, json!({})),
                // Plex replaced the part: old path gone, new path listed.
                (SEARCH, 200, movie("/media/Show/new.mkv", None)),
                (SEARCH, 200, movie("/media/Show/new.mkv", None)),
                (SEARCH, 200, movie("/media/Show/old.mkv", None)),
            ]
        )
        .await,
        vec!["old"]
    );
}

#[tokio::test]
async fn verified_add_refreshes_the_item_after_verification() {
    let ev = kind_event("one", "add");
    let mut extra = verify(0, 0);
    extra["refresh"] = json!(true);
    assert_eq!(
        verified(
            extra,
            &[&ev],
            vec![
                (LIBRARIES, 200, libraries(json!(false))),
                (SCAN, 200, json!({})),
                (SEARCH, 200, movie("/media/Show/one.mkv", None)),
                ("PUT /library/metadata/5/refresh", 200, json!({})),
            ]
        )
        .await,
        vec!["one"]
    );
}

#[tokio::test]
async fn unknown_intent_and_disabled_verification_stay_scan_only() {
    for (extra, kind) in [
        (verify(0, 0), "unknown"),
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
async fn failed_scan_is_not_verified() {
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 0),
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
async fn search_error_fails_verification() {
    let ev = kind_event("one", "add");
    assert!(verified(
        verify(0, 0),
        &[&ev],
        vec![
            (LIBRARIES, 200, libraries(json!(false))),
            (SCAN, 200, json!({})),
            (SEARCH, 500, json!({})),
        ]
    )
    .await
    .is_empty());
}
