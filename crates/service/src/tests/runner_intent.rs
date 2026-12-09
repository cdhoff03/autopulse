use crate::manager::PulseManager;
use crate::runner::PulseRunner;
use crate::settings::targets::{command::Command, Target};
use crate::tests::util::unique_db_url;
use autopulse_database::conn::{get_conn, get_pool};
use autopulse_database::models::NewScanEvent;
use std::path::Path;
use std::time::Duration;

fn command_manager(scope: &str, raw: String) -> PulseManager {
    let url = unique_db_url(scope);
    let mut settings = crate::settings::Settings::default();
    settings.app.database_url = url.clone();
    settings.targets.insert(
        "cmd".into(),
        Target::Command(Command {
            path: None,
            timeout: Some(20),
            raw: Some(raw),
            rewrite: None,
            filter: Default::default(),
        }),
    );
    let pool = get_pool(&url).unwrap();
    get_conn(&pool).unwrap().migrate().unwrap();
    PulseManager::new(settings, pool)
}

fn queued(path: &str, kind: &str) -> NewScanEvent {
    NewScanEvent {
        event_source: "sonarr".into(),
        file_path: path.into(),
        event_kind: kind.into(),
        found_status: "found".into(),
        can_process: chrono::Utc::now().naive_utc() - chrono::Duration::seconds(1),
        ..Default::default()
    }
}

async fn wait_for_lines(log: &Path, lines: usize) {
    for _ in 0..200 {
        let count = std::fs::read_to_string(log)
            .map(|s| s.lines().count())
            .unwrap_or(0);
        if count >= lines {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("command target did not log {lines} line(s)");
}

#[tokio::test]
async fn replacement_during_dispatch_redispatches_new_intent() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("calls.log");
    let release = dir.path().join("release");
    let raw = format!(
        "printf '%s %s\\n' \"$AUTOPULSE_EVENT_KIND\" \"$FILE_PATH\" >> '{}'; \
         i=0; while [ ! -e '{}' ] && [ $i -lt 400 ]; do sleep 0.025; i=$((i+1)); done",
        log.display(),
        release.display()
    );
    let manager = command_manager("runner-intent", raw);
    let path = "/media/race.mkv";
    let original = manager.add_event(&queued(path, "add")).await.unwrap();

    let runner_manager = manager.clone();
    let dispatch = tokio::spawn(async move {
        PulseRunner::new(&runner_manager)
            .update_process_status()
            .await
    });
    wait_for_lines(&log, 1).await;
    // Replace the intent while the add snapshot is still executing.
    let replaced = manager.add_event(&queued(path, "remove")).await.unwrap();
    assert_eq!(replaced.intent_revision, 1);
    std::fs::write(&release, "").unwrap();
    dispatch.await.unwrap().unwrap();

    let row = manager.get_event(&original.id).await.unwrap().unwrap();
    assert_eq!(row.process_status, "pending", "stale add result discarded");
    assert_eq!(row.event_kind, "remove");
    assert_eq!(row.targets_hit, "");

    PulseRunner::new(&manager)
        .update_process_status()
        .await
        .unwrap();
    let row = manager.get_event(&original.id).await.unwrap().unwrap();
    assert_eq!(row.process_status, "complete");
    assert_eq!(row.targets_hit, "cmd");
    assert_eq!(
        std::fs::read_to_string(&log).unwrap(),
        format!("add {path}\nremove {path}\n")
    );
}

#[tokio::test]
async fn failed_add_retry_is_reset_when_intent_changes() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("calls.log");
    let raw = format!(
        "printf '%s\\n' \"$AUTOPULSE_EVENT_KIND\" >> '{}'; [ \"$AUTOPULSE_EVENT_KIND\" != add ]",
        log.display()
    );
    let manager = command_manager("runner-retry-intent", raw);
    let path = "/media/retry.mkv";
    let original = manager.add_event(&queued(path, "add")).await.unwrap();

    PulseRunner::new(&manager)
        .update_process_status()
        .await
        .unwrap();
    let retry = manager.get_event(&original.id).await.unwrap().unwrap();
    assert_eq!(retry.process_status, "retry");
    assert_eq!(retry.failed_times, 1);
    assert!(retry.next_retry_at.is_some());

    let replaced = manager.add_event(&queued(path, "remove")).await.unwrap();
    assert_eq!(replaced.process_status, "pending");
    assert_eq!(replaced.failed_times, 0);
    assert_eq!(replaced.next_retry_at, None);

    // No backoff from the failed add delays the new intent.
    PulseRunner::new(&manager)
        .update_process_status()
        .await
        .unwrap();
    let row = manager.get_event(&original.id).await.unwrap().unwrap();
    assert_eq!(row.process_status, "complete");
    assert_eq!(row.failed_times, 0);
    assert_eq!(std::fs::read_to_string(&log).unwrap(), "add\nremove\n");
}
