use crate::settings::path_filter::PathFilter;
use crate::settings::rewrite::Rewrite;
use crate::settings::targets::TargetProcess;
use autopulse_database::models::ScanEvent;
use serde::{Deserialize, Serialize};
use tracing::{debug, error};

/// Command target
///
/// Note: Either `path` or `raw` must be set but not both
#[derive(Serialize, Clone, Deserialize)]
pub struct Command {
    /// Path to the command to run
    ///
    /// Example: `/path/to/script.sh`
    pub path: Option<String>,
    /// Timeout for the command in seconds (default: 10)
    ///
    /// Example: `5`
    pub timeout: Option<u64>,
    /// Raw command to run
    ///
    /// Example: `echo $FILE_PATH >> list.log`
    pub raw: Option<String>,
    /// Rewrite path for the file
    pub rewrite: Option<Rewrite>,
    /// Path filter matched against the target-rewritten path.
    #[serde(default)]
    pub filter: PathFilter,
}

impl Command {
    pub async fn run(&self, ev: &ScanEvent) -> anyhow::Result<()> {
        if self.path.is_some() && self.raw.is_some() {
            return Err(anyhow::anyhow!("command cannot have both path and raw"));
        }

        if self.path.is_none() && self.raw.is_none() {
            return Err(anyhow::anyhow!("command requires either path or raw"));
        }

        let ev_path = ev.get_path(&self.rewrite);

        if let Some(path) = self.path.clone() {
            let output = tokio::process::Command::new(path.clone())
                .env("FILE_PATH", &ev_path)
                .env("AUTOPULSE_EVENT_KIND", &ev.event_kind)
                .arg(&ev_path)
                .output();

            let timeout = self.timeout.unwrap_or(10);

            let output = tokio::time::timeout(std::time::Duration::from_secs(timeout), output)
                .await
                .map_err(|_| anyhow::anyhow!("command timed out"))??;

            debug!("command output: {:?}", output);

            if !output.status.success() {
                return Err(anyhow::anyhow!(
                    "command failed with status: {}",
                    output.status
                ));
            }
        }

        if let Some(raw) = self.raw.clone() {
            let output = tokio::process::Command::new("sh")
                .env("FILE_PATH", &ev_path)
                .env("AUTOPULSE_EVENT_KIND", &ev.event_kind)
                .arg("-c")
                .arg(&raw)
                .output();

            let timeout = self.timeout.unwrap_or(10);

            let output = tokio::time::timeout(std::time::Duration::from_secs(timeout), output)
                .await
                .map_err(|_| anyhow::anyhow!("command timed out"))??;

            if !output.status.success() {
                return Err(anyhow::anyhow!(
                    "command failed with status: {}",
                    output.status
                ));
            }

            debug!("command output: {:?}", output);
        }

        Ok(())
    }
}

impl TargetProcess for Command {
    async fn process(&self, evs: &[&ScanEvent]) -> anyhow::Result<Vec<String>> {
        let mut succeeded = Vec::new();

        for ev in evs {
            if let Err(e) = self.run(ev).await {
                error!("failed to process '{}': {}", ev.get_path(&self.rewrite), e);
            } else {
                succeeded.push(ev.id.clone());
            }
        }

        Ok(succeeded)
    }
}

#[cfg(test)]
mod tests {
    use super::Command;
    use autopulse_database::models::ScanEvent;

    fn scan_event() -> ScanEvent {
        let now = chrono::Utc::now().naive_utc();

        ScanEvent {
            id: "event-id".to_string(),
            event_source: "manual".to_string(),
            event_timestamp: now,
            file_path: "/media/movie.mkv".to_string(),
            event_kind: "unknown".to_string(),
            intent_revision: 0,
            file_hash: None,
            process_status: "pending".to_string(),
            found_status: "found".to_string(),
            failed_times: 0,
            next_retry_at: None,
            targets_hit: String::new(),
            found_at: None,
            processed_at: None,
            created_at: now,
            updated_at: now,
            can_process: now,
        }
    }

    #[tokio::test]
    async fn raw_and_path_commands_receive_file_path_and_event_kind() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("env.log");
        let mut ev = scan_event();
        ev.event_kind = "remove".to_string();

        let raw = Command {
            path: None,
            timeout: None,
            raw: Some(format!(
                "printf 'raw %s %s\\n' \"$AUTOPULSE_EVENT_KIND\" \"$FILE_PATH\" >> '{}'",
                out.display()
            )),
            rewrite: None,
            filter: Default::default(),
        };
        raw.run(&ev).await.unwrap();

        // `sh <event path>` runs the event path as the script (`$0`), so the
        // test also works where temp dirs are noexec.
        let script = dir.path().join("target.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf 'path %s %s %s\\n' \"$AUTOPULSE_EVENT_KIND\" \"$FILE_PATH\" \"$0\" >> '{}'\n",
                out.display()
            ),
        )
        .unwrap();
        let path = Command {
            path: Some("sh".to_string()),
            timeout: None,
            raw: None,
            rewrite: None,
            filter: Default::default(),
        };
        ev.event_kind = "unknown".to_string();
        ev.file_path = script.display().to_string();
        path.run(&ev).await.unwrap();

        let script = script.display();
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            format!("raw remove /media/movie.mkv\npath unknown {script} {script}\n")
        );
    }

    #[tokio::test]
    async fn run_rejects_command_without_path_or_raw() {
        let command = Command {
            path: None,
            timeout: None,
            raw: None,
            rewrite: None,
            filter: Default::default(),
        };

        let err = command
            .run(&scan_event())
            .await
            .expect_err("empty command target should fail");

        assert!(
            err.to_string()
                .contains("command requires either path or raw"),
            "unexpected error: {err}"
        );
    }
}
