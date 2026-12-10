use super::{Request, RequestBuilderPerform};
use crate::settings::path_filter::PathFilter;
use crate::settings::rewrite::Rewrite;
use crate::settings::targets::TargetProcess;
use anyhow::Context;
use autopulse_database::models::{EventKind, ScanEvent};
use autopulse_utils::{get_url, RuntimePath};
use reqwest::header;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use tracing::{debug, error, trace, warn};

/// Scans cover the event's directory (a path with an extension scans its parent,
/// anything else scans itself). `remove` events instead
/// scan the folder directly under the most specific matching library location (the
/// show or movie folder), with or without `verify`: when the arr deleted that folder
/// too, Plex fails a scan whose parent is missing ("Failed to create parent
/// iterator") and never marks the media missing. Identical remove scans in one batch
/// are sent once.
#[derive(Serialize, Deserialize, Clone)]
pub struct Plex {
    /// URL to the Plex server
    pub url: String,
    /// API token for the Plex server
    pub token: String,
    /// Whether to refresh metadata of the file (default: false)
    #[serde(default)]
    pub refresh: bool,
    /// Whether to analyze the file (default: false)
    #[serde(default)]
    pub analyze: bool,
    /// Empty library trash when Plex reports scan completion (default: false).
    /// Removes all unavailable items in each scanned library, not just the scanned paths.
    #[serde(default)]
    pub empty_trash: bool,
    /// Rewrite path for the file
    pub rewrite: Option<Rewrite>,
    /// Path filter matched against the target-rewritten path.
    #[serde(default)]
    pub filter: PathFilter,
    /// HTTP request options
    #[serde(default)]
    pub request: Request,
    /// Verify that Plex reconciled add/remove events after scanning (default: disabled)
    #[serde(default)]
    pub verify: Verify,
}

/// Post-scan verification for events with a known intent.
///
/// Plex answers `200` to a section refresh even when it queues, deduplicates or drops
/// the request because the section is already updating. With verification enabled:
///
/// - Plex is asked which items list the path with the section `file` filter, so the
///   check does not depend on titles or search ranking (movie and show libraries;
///   other library types keep the scan-only behaviour);
/// - an `add` event succeeds once Plex lists a live part at the exact path. If a part
///   was already listed there before the scan (same-path upgrade), its size must change
///   or Plex must be seen updating or rescanning a library that was idle before the
///   scan (a scan already running then may have dropped ours);
/// - a `remove` event succeeds once no live part remains at the path (or under the
///   directory). Plex must drop missing parts: keep its default "empty trash
///   automatically after every scan" or set `empty_trash`;
/// - unreconciled events fail so the runner retries them and re-issues the scan. Size
///   `opts.max_retries` for how long Plex may stay busy: the backoff doubles per retry
///   (4s, 8s, ...), so the default 5 covers about 5 minutes and 10 about 35 minutes.
///   Each attempt blocks the runner for up to `timeout` plus a bounded final round;
/// - events with an unknown intent keep the scan-only behaviour.
///
/// Verified add events run `refresh`/`analyze` only after Plex lists the part; verified
/// remove events skip them.
///
/// A long library refresh (for example a full section refresh analysing new media)
/// can outlast every retry, and Plex ignores targeted scans meanwhile. With
/// `busy_timeout` set, an event that is still unreconciled while any library is
/// refreshing is deferred instead: it is retried after `busy_interval` seconds
/// without spending a retry, and its scan is re-sent then. Any library counts because
/// Plex runs one scan at a time, so a long TV refresh also holds back Movies scans. If
/// a library was already refreshing before the scan, the attempt checks once and
/// defers without waiting for `timeout`; this trades latency (one `busy_interval`)
/// for retry budget. The end-of-attempt check uses the last successful library
/// status read. Deferral stops `busy_timeout` seconds after the event was queued;
/// after that, failures count again so a wedged library still ends in a visible
/// failure.
///
/// ```yml
/// targets:
///   my_plex:
///     type: plex
///     url: http://localhost:32400
///     token: "<PLEX_TOKEN>"
///     verify:
///       enabled: true
///       timeout: 30
///       interval: 2
///       busy_timeout: 21600
///       busy_interval: 60
/// ```
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Verify {
    /// Whether to verify add/remove events (default: false)
    pub enabled: bool,
    /// Maximum seconds to wait for Plex to reconcile within one attempt (default: 30)
    pub timeout: u64,
    /// Seconds between verification checks, minimum 1 (default: 2)
    pub interval: u64,
    /// Seconds after an event was queued during which any refreshing library defers it
    /// without spending a retry; 0 disables deferral (default: 0)
    pub busy_timeout: u64,
    /// Seconds before a deferred event is retried, minimum 1 (default: 60)
    pub busy_interval: u64,
}

impl Default for Verify {
    fn default() -> Self {
        Self {
            enabled: false,
            timeout: 30,
            interval: 2,
            busy_timeout: 0,
            busy_interval: 60,
        }
    }
}

/// Result of processing a batch: events that succeeded, and events that did not
/// succeed only because a Plex library was busy (retry later without counting a
/// failure).
#[derive(Debug, Default)]
pub struct PlexOutcome {
    pub succeeded: Vec<String>,
    pub deferred: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expectation {
    Present,
    Absent,
}

fn expectation(ev: &ScanEvent) -> Option<Expectation> {
    if ev.event_kind == EventKind::Add.to_string() {
        Some(Expectation::Present)
    } else if ev.event_kind == EventKind::Remove.to_string() {
        Some(Expectation::Absent)
    } else {
        None
    }
}

struct PendingVerification {
    id: String,
    path: String,
    expectation: Expectation,
    libraries: Vec<Library>,
    /// Add: sizes of parts already listed at the path before the scan.
    previous_sizes: Option<Vec<Option<i64>>>,
    /// Whether a busy library may defer this event instead of failing it.
    can_defer: bool,
}

/// Path lookups per (library key, path); `None` for libraries without an item listing.
type PathCache = HashMap<(String, String), Option<Vec<Metadata>>>;

impl Expectation {
    /// Adds need the exact file; removes cover everything under a directory.
    fn matcher(self) -> fn(&str, &str) -> bool {
        match self {
            Self::Present => path_matches,
            Self::Absent => part_under,
        }
    }
}

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Media {
    #[serde(rename = "Part")]
    pub part: Vec<Part>,
}

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Part {
    // pub id: i64,
    pub key: String,
    // pub duration: Option<i64>,
    pub file: String,
    #[serde(default)]
    pub size: Option<i64>,
    // pub size: i64,
    // pub audio_profile: Option<String>,
    // pub container: Option<String>,
    // pub video_profile: Option<String>,
    // pub has_thumbnail: Option<String>,
    // pub has64bit_offsets: Option<bool>,
    // pub optimized_for_streaming: Option<bool>,
}

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    pub key: String,
    #[serde(rename = "Media")]
    pub media: Option<Vec<Media>>,
    #[serde(rename = "type")]
    pub t: String,
    /// Set by Plex for items in the library trash (media no longer available).
    #[serde(default)]
    pub deleted_at: Option<i64>,
}

#[doc(hidden)]
#[derive(Deserialize, Clone, Debug)]
struct Location {
    path: String,
}

#[doc(hidden)]
#[derive(Deserialize, Clone, Debug)]
struct Library {
    title: String,
    key: String,
    refreshing: Option<bool>,
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(rename = "scannedAt")]
    scanned_at: Option<u64>,
    #[serde(rename = "Location")]
    location: Vec<Location>,
}

struct LibraryCleanup {
    scanned_at: Option<u64>,
    event_ids: HashSet<String>,
    scan_failed: bool,
    /// A library (any, as Plex scans one at a time) was refreshing before our scans.
    busy: bool,
    /// Every event is verified and may be deferred while any library is busy.
    all_deferrable: bool,
}

#[doc(hidden)]
#[derive(Deserialize, Clone)]
#[serde(rename_all = "PascalCase")]
struct LibraryMediaContainer {
    directory: Option<Vec<Library>>,
    metadata: Option<Vec<Metadata>>,
}

#[doc(hidden)]
#[derive(Deserialize, Clone)]
#[serde(rename_all = "PascalCase")]
struct SearchResult {
    metadata: Option<Metadata>,
}

#[doc(hidden)]
#[derive(Deserialize, Clone)]
#[serde(rename_all = "PascalCase")]
struct SearchLibraryMediaContainer {
    #[serde(default)]
    search_result: Vec<SearchResult>,
}

#[doc(hidden)]
#[derive(Deserialize, Clone)]
#[serde(rename_all = "PascalCase")]
struct LibraryResponse {
    media_container: LibraryMediaContainer,
}

#[doc(hidden)]
#[derive(Deserialize, Clone)]
#[serde(rename_all = "PascalCase")]
struct SearchLibraryResponse {
    media_container: SearchLibraryMediaContainer,
}

fn path_matches(part_file: &str, path: &str) -> bool {
    let part_file = RuntimePath::new(part_file);
    let path = RuntimePath::new(path);

    if path.is_directory() {
        part_file.starts_with(path)
    } else {
        part_file.equals(path)
    }
}

fn has_matching_media(media: &[Media], path: &str) -> bool {
    media.iter().any(|media_item| {
        media_item
            .part
            .iter()
            .any(|part| path_matches(&part.file, path))
    })
}

/// Component-wise prefix match: exact for files, and covers everything under a
/// directory even when its name looks like a file (`Mr. Robot`).
fn part_under(part_file: &str, path: &str) -> bool {
    RuntimePath::new(part_file).starts_with(RuntimePath::new(path))
}

fn live_matching_parts<'a>(
    items: &'a [Metadata],
    path: &'a str,
    matcher: fn(&str, &str) -> bool,
) -> impl Iterator<Item = &'a Part> + 'a {
    items
        .iter()
        .filter(|item| item.deleted_at.is_none())
        .flat_map(|item| item.media.iter().flatten())
        .flat_map(|media| media.part.iter())
        .filter(move |part| matcher(&part.file, path))
}

fn sorted_sizes<'a>(parts: impl Iterator<Item = &'a Part>) -> Vec<Option<i64>> {
    let mut sizes = parts.map(|part| part.size).collect::<Vec<_>>();
    sizes.sort_unstable();
    sizes
}

fn scan_directory(path: &str) -> &str {
    RuntimePath::new(path).parent_or_self().as_str()
}

/// Whether the last component ends in something shaped like a file extension:
/// 1-5 ASCII alphanumerics after a non-empty stem. Folder names such as
/// `Mr. Robot` or `Dr. No (1962)` fail this (space, parentheses); ambiguous
/// names (`S.H.I.E.L.D`, `Show.S01`) count as files, which only over-scans.
fn has_file_extension(path: RuntimePath<'_>) -> bool {
    path.file_name()
        .and_then(|name| name.rsplit_once('.'))
        .is_some_and(|(stem, extension)| {
            !stem.is_empty()
                && (1..=5).contains(&extension.len())
                && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

/// Remove scans target the top-level folder under the most specific matching
/// library location, whose parent (the location) exists even when the arr
/// deleted the whole show/movie folder. A path directly under the location is
/// scanned itself (trailing separators dropped) unless it looks like a file (a
/// loose file scans the location), so a dotted folder such as `Mr. Robot` or
/// `Dr. No (1962)` does not trigger a whole-library scan.
fn remove_scan_directory<'a>(path: &'a str, library: &Library) -> &'a str {
    let event_path = RuntimePath::new(path);
    let root = library
        .location
        .iter()
        .map(|location| RuntimePath::new(&location.path))
        .filter(|location| event_path.starts_with(*location))
        .map(|location| location.component_count())
        .max();

    match root {
        Some(root) if event_path.component_count() > root + 1 => event_path
            .prefix(root + 1)
            .map_or_else(|| scan_directory(path), |top| top.as_str()),
        Some(root)
            if event_path.component_count() == root + 1 && !has_file_extension(event_path) =>
        {
            event_path
                .prefix(root + 1)
                .map_or(path, |folder| folder.as_str())
        }
        _ => scan_directory(path),
    }
}

impl Plex {
    fn get_client(&self) -> anyhow::Result<reqwest::Client> {
        let mut headers = header::HeaderMap::new();

        headers.insert("X-Plex-Token", self.token.parse()?);
        headers.insert("Accept", "application/json".parse()?);

        self.request
            .client_builder(headers)
            .build()
            .map_err(Into::into)
    }

    async fn libraries(&self) -> anyhow::Result<Vec<Library>> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join("library/sections")?;

        let res = client.get(url).perform().await?;

        let libraries: LibraryResponse = res.json().await?;

        Ok(libraries.media_container.directory.unwrap_or_default())
    }

    fn get_libraries(&self, libraries: &[Library], path: &str) -> Vec<Library> {
        let event_path = RuntimePath::new(path);
        let mut matches: Vec<(usize, &Library)> = vec![];

        for library in libraries {
            for location in &library.location {
                let location_path = RuntimePath::new(&location.path);
                if event_path.starts_with(location_path) {
                    matches.push((location_path.component_count(), library));
                }
            }
        }

        // Most-specific (highest component count) match first
        matches.sort_by(|(components_a, _), (components_b, _)| components_b.cmp(components_a));

        matches
            .into_iter()
            .map(|(_, library)| library.clone())
            .collect()
    }

    async fn get_episodes(&self, key: &str) -> anyhow::Result<LibraryResponse> {
        let client = self.get_client()?;

        // remove last part of the key
        let key = key.rsplit_once('/').map(|x| x.0).unwrap_or(key);

        let url =
            get_url(&self.url)?.join(&format!("{}/allLeaves", key.trim_start_matches('/')))?;

        let res = client.get(url).perform().await?;

        let lib: LibraryResponse = res.json().await?;

        Ok(lib)
    }

    fn get_search_term(&self, path: &str) -> anyhow::Result<String> {
        let parent_or_directory = RuntimePath::new(path).parent_or_self();
        let components = parent_or_directory.normal_components().collect::<Vec<_>>();

        let chosen = components
            .iter()
            .rev()
            .copied()
            .find(|component| !component.contains("Season") && !component.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                // All components were "Season N": use normalized components,
                // not raw source, to keep drive letters/UNC/backslashes out
                components.join(" ")
            });

        Ok(chosen
            .split_whitespace()
            .filter(|part| {
                ["(", ")", "[", "]", "{", "}"]
                    .iter()
                    .all(|character| !part.contains(character))
            })
            .collect::<Vec<_>>()
            .join(" "))
    }

    /// Finds items with a part matching `path`. With `shrink` the search term is
    /// shortened word by word until something matches; without it only the full
    /// term is tried (cheap enough for polling).
    async fn search_items(&self, path: &str, shrink: bool) -> anyhow::Result<Vec<Metadata>> {
        let client = self.get_client()?;
        // let mut url = get_url(&self.url)?.join(&format!("library/sections/{}/all", library.key))?;

        let mut results = vec![];

        let rel_path = path.to_string();

        trace!("searching for item with relative path: {}", rel_path);

        let mut search_term = self.get_search_term(&rel_path)?;

        while !search_term.is_empty() {
            let mut url = get_url(&self.url)?.join("library/search")?;

            url.query_pairs_mut().append_pair("includeCollections", "1");
            url.query_pairs_mut()
                .append_pair("includeExternalMedia", "1");
            url.query_pairs_mut()
                .append_pair("searchTypes", "movies,people,tv");
            url.query_pairs_mut().append_pair("limit", "100");

            trace!("searching for item with term: {}", search_term);

            url.query_pairs_mut()
                // .append_pair("title", search_term.as_str());
                .append_pair("query", search_term.as_str());

            let res = client.get(url).perform().await?;

            let lib: SearchLibraryResponse = res.json().await?;

            let mut metadata = lib
                .media_container
                .search_result
                .into_iter()
                .filter_map(|s| s.metadata)
                .collect::<Vec<_>>();

            // sort episodes then movies to the front, then the rest
            metadata.sort_by(|a, b| {
                if a.t == "episode" && b.t != "episode" {
                    std::cmp::Ordering::Less
                } else if a.t != "episode" && b.t == "episode" {
                    std::cmp::Ordering::Greater
                } else if a.t == "movie" && b.t != "movie" && b.t != "episode" {
                    std::cmp::Ordering::Less
                } else if a.t != "movie" && a.t != "episode" && b.t == "movie" {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Equal
                }
            });

            for item in &metadata {
                if item.t == "show" {
                    let episodes = self.get_episodes(&item.key).await?;

                    if let Some(episode_metadata) = episodes.media_container.metadata {
                        for episode in episode_metadata {
                            if let Some(media) = &episode.media {
                                if has_matching_media(media, path) {
                                    results.push(episode.clone());
                                }
                            }
                        }
                    }
                } else if let Some(media) = &item.media {
                    // For movies and other content types
                    if has_matching_media(media, path) {
                        results.push(item.clone());
                    }
                }
            }

            trace!(
                "found {} out of {} items matching search",
                results.len(),
                metadata.len()
            );

            if results.is_empty() && shrink {
                let mut search_parts = search_term.split_whitespace().collect::<Vec<_>>();
                search_parts.pop();
                search_term = search_parts.join(" ");
            } else {
                break;
            }
        }

        // if show + episode then remove duplicates
        results.dedup_by_key(|item| item.key.clone());

        Ok(results)
    }

    async fn _get_items(&self, library: &Library, path: &str) -> anyhow::Result<Vec<Metadata>> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("library/sections/{}/all", library.key))?;

        let res = client.get(url).perform().await?;

        let lib: LibraryResponse = res.json().await?;

        let mut parts = vec![];

        // TODO: Reduce the amount of data needed to be searched
        for item in lib.media_container.metadata.unwrap_or_default() {
            match item.t.as_str() {
                "show" => {
                    let episodes = self.get_episodes(&item.key).await?;

                    for episode in episodes.media_container.metadata.unwrap_or_default() {
                        if let Some(media) = &episode.media {
                            if has_matching_media(media, path) {
                                parts.push(episode.clone());
                            }
                        }
                    }
                }
                _ => {
                    if let Some(media) = &item.media {
                        if has_matching_media(media, path) {
                            parts.push(item.clone());
                        }
                    }
                }
            }
        }

        Ok(parts)
    }

    /// Refreshes/analyzes items as configured. Returns false if any request failed.
    async fn refresh_and_analyze(
        &self,
        items: Vec<Metadata>,
        processed_items: &mut HashSet<String>,
    ) -> bool {
        let mut all_success = true;

        for item in items {
            if processed_items.contains(&item.key) {
                debug!("already processed item '{}' earlier, skipping", item.key);
                continue;
            }

            if self.refresh {
                match self.refresh_item(&item.key).await {
                    Ok(()) => debug!("refreshed metadata '{}'", item.key),
                    Err(e) => {
                        error!("failed to refresh metadata for '{}': {}", item.key, e);
                        all_success = false;
                    }
                }
            }

            if self.analyze {
                match self.analyze_item(&item.key).await {
                    Ok(()) => debug!("analyzed metadata '{}'", item.key),
                    Err(e) => {
                        error!("failed to analyze metadata for '{}': {}", item.key, e);
                        all_success = false;
                    }
                }
            }

            processed_items.insert(item.key);
        }

        all_success
    }

    /// Items in `library` with a part whose file contains `path`, looked up with the
    /// section `file` filter (independent of titles and search ranking). `None` when
    /// the library type has no item listing to filter.
    async fn list_by_path(
        &self,
        library: &Library,
        path: &str,
    ) -> anyhow::Result<Option<Vec<Metadata>>> {
        let item_type = match library.kind.as_deref() {
            Some("movie") => "1",
            Some("show") => "4",
            _ => return Ok(None),
        };

        let client = self.get_client()?;
        let mut url = get_url(&self.url)?.join(&format!("library/sections/{}/all", library.key))?;
        // Filter on the last component only; exact matching stays local, where
        // separators and case follow `RuntimePath` rules.
        let runtime_path = RuntimePath::new(path);
        let filter = runtime_path.normal_components().last().unwrap_or(path);
        url.query_pairs_mut()
            .append_pair("type", item_type)
            .append_pair("file", filter);

        let res = client.get(url).perform().await?;
        let lib: LibraryResponse = res.json().await?;

        Ok(Some(lib.media_container.metadata.unwrap_or_default()))
    }

    /// Live items listing `path` across `libraries`, `None` when any of them does
    /// not support path lookups. Cached per round so a batch repeats no lookups.
    async fn find_live_items(
        &self,
        libraries: &[Library],
        path: &str,
        matcher: fn(&str, &str) -> bool,
        cache: &mut PathCache,
    ) -> anyhow::Result<Option<Vec<Metadata>>> {
        let mut matched = vec![];

        for library in libraries {
            let cache_key = (library.key.clone(), path.to_string());
            let items = match cache.get(&cache_key) {
                Some(items) => items.clone(),
                None => {
                    let items = self.list_by_path(library, path).await?;
                    cache.insert(cache_key, items.clone());
                    items
                }
            };

            // Any library without an item listing makes the path unverifiable.
            let Some(items) = items else { return Ok(None) };
            matched.extend(items.into_iter().filter(|item| {
                live_matching_parts(std::slice::from_ref(item), path, matcher)
                    .next()
                    .is_some()
            }));
        }

        Ok((!libraries.is_empty()).then_some(matched))
    }

    /// Records what Plex lists for the path before scanning. `None` when the path's
    /// libraries cannot be verified (the event then keeps the scan-only behaviour).
    async fn prepare_verification(
        &self,
        ev_id: &str,
        path: &str,
        expectation: Expectation,
        libraries: Vec<Library>,
        cache: &mut PathCache,
    ) -> anyhow::Result<Option<PendingVerification>> {
        let matcher = expectation.matcher();
        let Some(items) = self
            .find_live_items(&libraries, path, matcher, cache)
            .await?
        else {
            warn!("cannot verify '{path}': not every matching library is a movie or show library");
            return Ok(None);
        };

        let previous_sizes = (expectation == Expectation::Present && !items.is_empty())
            .then(|| sorted_sizes(live_matching_parts(&items, path, matcher)));

        Ok(Some(PendingVerification {
            id: ev_id.to_string(),
            path: path.to_string(),
            expectation,
            libraries,
            previous_sizes,
            can_defer: false,
        }))
    }

    /// Checks whether Plex reflects the expectation. Returns the live matching items
    /// (empty for removes) when reconciled.
    async fn check_reconciled(
        &self,
        item: &PendingVerification,
        scan_observed: bool,
        cache: &mut PathCache,
    ) -> anyhow::Result<Option<Vec<Metadata>>> {
        let matcher = item.expectation.matcher();
        // Unverifiable is never reconciled: an empty default would read as "removed".
        let Some(items) = self
            .find_live_items(&item.libraries, &item.path, matcher, cache)
            .await?
        else {
            return Ok(None);
        };

        match item.expectation {
            Expectation::Absent => Ok(items.is_empty().then(Vec::new)),
            Expectation::Present => {
                if items.is_empty() {
                    return Ok(None);
                }

                let changed = match &item.previous_sizes {
                    None => true,
                    Some(previous) => {
                        scan_observed
                            || sorted_sizes(live_matching_parts(&items, &item.path, matcher))
                                != *previous
                    }
                };

                Ok(changed.then_some(items))
            }
        }
    }

    /// Whether a busy library may still defer `ev` instead of failing it.
    fn can_defer(&self, ev: &ScanEvent) -> bool {
        if self.verify.busy_timeout == 0 {
            return false;
        }
        let age = chrono::Utc::now().naive_utc() - ev.created_at;
        // Capped so a misconfigured timeout cannot overflow the conversion.
        let limit = chrono::Duration::seconds(self.verify.busy_timeout.min(i32::MAX as u64) as i64);
        age < limit
    }

    async fn verify_events(
        &self,
        mut pending: Vec<PendingVerification>,
        busy_before: &HashSet<String>,
        succeeded: &mut HashMap<String, bool>,
        deferred: &mut HashSet<String>,
    ) {
        // Capped so a misconfigured timeout cannot overflow the deadline arithmetic.
        let timeout = std::time::Duration::from_secs(self.verify.timeout.min(3600));
        let interval = std::time::Duration::from_secs(self.verify.interval.max(1));
        let deadline = tokio::time::Instant::now() + timeout;
        // Bounds a slow final round so a large batch cannot stall the runner.
        let hard_deadline = deadline + timeout.max(std::time::Duration::from_secs(10));

        // Library scan state read before our scans, to recognise scans that start and
        // finish between polls. A library already updating then gives no signal: its
        // scan may have dropped ours, so only a size change counts there.
        let baseline: HashMap<String, Option<u64>> = pending
            .iter()
            .flat_map(|item| item.libraries.iter())
            .filter(|library| library.refreshing != Some(true))
            .map(|library| (library.key.clone(), library.scanned_at))
            .collect();
        let mut observed_updating: HashSet<String> = HashSet::new();
        // Library keys refreshing at the latest successful status read.
        let mut last_refreshing: Option<HashSet<String>> = None;

        loop {
            let final_round = tokio::time::Instant::now() >= deadline;

            // `None` when the status read failed: no scan can be counted this round.
            let refreshing: Option<HashSet<String>> = match self.libraries().await {
                Ok(libraries) => {
                    for library in &libraries {
                        let Some(before) = baseline.get(&library.key) else {
                            continue;
                        };
                        let scanned_later = library
                            .scanned_at
                            .zip(*before)
                            .is_some_and(|(now, then)| now > then);
                        if scanned_later || library.refreshing == Some(true) {
                            observed_updating.insert(library.key.clone());
                        }
                    }
                    Some(
                        libraries
                            .into_iter()
                            .filter(|library| library.refreshing == Some(true))
                            .map(|library| library.key)
                            .collect(),
                    )
                }
                Err(e) => {
                    warn!("failed to get Plex library status while verifying: {e:#}");
                    None
                }
            };
            if refreshing.is_some() {
                last_refreshing.clone_from(&refreshing);
            }
            let is_refreshing =
                |key: &str| refreshing.as_ref().is_some_and(|keys| keys.contains(key));
            // A library refreshing since before our scans is a long refresh; Plex scans
            // one library at a time, so it likely held back or dropped ours.
            let long_refresh = busy_before.iter().any(|key| is_refreshing(key));

            let mut cache = PathCache::new();
            let mut still_pending = vec![];

            for item in pending {
                let busy = item
                    .libraries
                    .iter()
                    .any(|library| is_refreshing(&library.key));
                // During a long refresh: check once, then defer instead of waiting.
                let busy_before_scan = item.can_defer && long_refresh;

                // Results cannot have changed while the section is still updating;
                // the final round checks regardless.
                if tokio::time::Instant::now() >= hard_deadline
                    || (!final_round && busy && !busy_before_scan)
                {
                    still_pending.push(item);
                    continue;
                }

                // Only a finished scan counts: one seen starting (or still running on
                // the final round) may not have re-read the file yet.
                let scan_observed = refreshing.is_some()
                    && item.libraries.iter().any(|library| {
                        observed_updating.contains(&library.key) && !is_refreshing(&library.key)
                    });

                match self
                    .check_reconciled(&item, scan_observed, &mut cache)
                    .await
                {
                    Ok(Some(items)) => {
                        debug!("verified {:?} for '{}'", item.expectation, item.path);

                        if item.expectation == Expectation::Present
                            && (self.refresh || self.analyze)
                            && !self.refresh_and_analyze(items, &mut HashSet::new()).await
                        {
                            succeeded.insert(item.id, false);
                        }
                    }
                    Ok(None) if busy_before_scan => {
                        warn!(
                            "Plex is busy refreshing a library; deferring {:?} for '{}' without spending a retry",
                            item.expectation, item.path
                        );
                        deferred.insert(item.id.clone());
                        succeeded.insert(item.id, false);
                    }
                    Ok(None) => still_pending.push(item),
                    Err(e) => {
                        error!("failed to verify '{}' in Plex: {e:#}", item.path);
                        succeeded.insert(item.id, false);
                    }
                }
            }

            pending = still_pending;

            let now = tokio::time::Instant::now();
            if pending.is_empty() || final_round || now >= hard_deadline {
                break;
            }

            tokio::time::sleep(interval.min(deadline.saturating_duration_since(now))).await;
        }

        for item in pending {
            // Any refreshing library may hold back this event's scan.
            let busy = item.can_defer
                && last_refreshing
                    .as_ref()
                    .is_some_and(|keys| !keys.is_empty());
            if busy {
                warn!(
                    "Plex has not reconciled {:?} for '{}' while a library is refreshing; deferring without spending a retry",
                    item.expectation, item.path
                );
                deferred.insert(item.id.clone());
            } else {
                warn!(
                    "Plex has not reconciled {:?} for '{}' within {}s; will retry",
                    item.expectation, item.path, self.verify.timeout
                );
            }
            succeeded.insert(item.id, false);
        }
    }

    async fn refresh_item(&self, key: &str) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("{}/refresh", key.trim_start_matches('/')))?;

        client.put(url).perform().await.map(|_| ())
    }

    async fn analyze_item(&self, key: &str) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("{}/analyze", key.trim_start_matches('/')))?;

        client.put(url).perform().await.map(|_| ())
    }

    async fn scan(&self, library: &Library, path: &str) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let mut url =
            get_url(&self.url)?.join(&format!("library/sections/{}/refresh", library.key))?;

        url.query_pairs_mut().append_pair("path", path);

        client.get(url).perform().await.map(|_| ())
    }

    async fn empty_library_trash(
        &self,
        key: &str,
        scanned_at: Option<u64>,
    ) -> anyhow::Result<bool> {
        let scan_finished = tokio::time::timeout(std::time::Duration::from_secs(300), async {
            let started_at = tokio::time::Instant::now();
            let mut observed_scan = false;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let library = self
                    .libraries()
                    .await?
                    .into_iter()
                    .find(|library| library.key == key)
                    .context("scanned library no longer exists")?;
                match library.refreshing {
                    Some(true) => observed_scan = true,
                    Some(false) => {
                        // Idle alone can mean queued. A newer timestamp also catches
                        // short scans that start and finish between polls.
                        let scan_finished = scanned_at
                            .zip(library.scanned_at)
                            .is_some_and(|(before, after)| after > before);
                        if observed_scan || scan_finished {
                            return Ok::<_, anyhow::Error>(true);
                        }
                    }
                    None => anyhow::bail!("Plex did not report the library scan status"),
                }
                if !observed_scan && started_at.elapsed() >= std::time::Duration::from_secs(5) {
                    return Ok(false);
                }
            }
        })
        .await
        .context("timed out waiting for Plex library scan to finish")??;

        if !scan_finished {
            return Ok(false);
        }

        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("library/sections/{key}/emptyTrash"))?;
        client.put(url).perform().await.map(|_| true)
    }
}

impl TargetProcess for Plex {
    async fn process(&self, evs: &[&ScanEvent]) -> anyhow::Result<Vec<String>> {
        Ok(self.process_outcome(evs).await?.succeeded)
    }
}

impl Plex {
    /// Seconds before a deferred event is retried.
    pub fn busy_interval(&self) -> u64 {
        self.verify.busy_interval.clamp(1, 86_400)
    }

    /// Processes `evs`, also reporting events deferred because a library was busy.
    pub async fn process_outcome(&self, evs: &[&ScanEvent]) -> anyhow::Result<PlexOutcome> {
        let libraries = self.libraries().await.context("failed to get libraries")?;
        // Plex runs one scan at a time, so a refresh in any library holds back ours.
        let busy_before: HashSet<String> = libraries
            .iter()
            .filter(|library| library.refreshing == Some(true))
            .map(|library| library.key.clone())
            .collect();

        let mut succeeded: HashMap<String, bool> = HashMap::new();
        let mut cleanups: HashMap<String, LibraryCleanup> = HashMap::new();
        let mut verifications: Vec<PendingVerification> = vec![];
        let mut prepare_cache = PathCache::new();
        // Successful remove scans per (library key, path); siblings share one scan.
        let mut scanned_removes: HashSet<(String, String)> = HashSet::new();

        for ev in evs {
            let succeeded_entry = succeeded.entry(ev.id.clone()).or_insert(true);

            let ev_path = ev.get_path(&self.rewrite);
            let matched_libraries = self.get_libraries(&libraries, &ev_path);

            if matched_libraries.is_empty() {
                error!("no matching library for {ev_path}");

                *succeeded_entry = false;

                continue;
            }

            let mut verify_expectation = if self.verify.enabled {
                expectation(ev)
            } else {
                None
            };
            let is_remove = ev.event_kind == EventKind::Remove.to_string();

            if let Some(expectation) = verify_expectation {
                match self
                    .prepare_verification(
                        &ev.id,
                        &ev_path,
                        expectation,
                        matched_libraries.clone(),
                        &mut prepare_cache,
                    )
                    .await
                {
                    Ok(Some(mut pending)) => {
                        pending.can_defer = self.can_defer(ev);
                        verifications.push(pending);
                    }
                    Ok(None) => verify_expectation = None,
                    Err(e) => {
                        // Still scan; the event fails and retries.
                        error!("failed to read Plex state before scanning '{ev_path}': {e:#}");
                        *succeeded_entry = false;
                    }
                }
            }

            let mut processed_items = HashSet::new();

            for library in matched_libraries {
                trace!("found library '{}' for {ev_path}", library.title);

                let scan_path = if is_remove {
                    remove_scan_directory(&ev_path, &library)
                } else {
                    scan_directory(&ev_path)
                };
                let scan_result = if is_remove {
                    let path = scan_path;
                    let scan_key = (library.key.clone(), path.to_string());
                    if scanned_removes.contains(&scan_key) {
                        trace!("already scanned '{path}' in this batch");
                        Ok(())
                    } else {
                        let result = self.scan(&library, path).await;
                        if result.is_ok() {
                            scanned_removes.insert(scan_key);
                        }
                        result
                    }
                } else {
                    self.scan(&library, scan_path).await
                };
                if self.empty_trash {
                    let cleanup =
                        cleanups
                            .entry(library.key.clone())
                            .or_insert_with(|| LibraryCleanup {
                                scanned_at: library.scanned_at,
                                event_ids: HashSet::new(),
                                scan_failed: false,
                                busy: !busy_before.is_empty(),
                                all_deferrable: true,
                            });
                    cleanup.event_ids.insert(ev.id.clone());
                    cleanup.scan_failed |= scan_result.is_err();
                    cleanup.all_deferrable &= verify_expectation.is_some() && self.can_defer(ev);
                }

                match scan_result {
                    Ok(()) => {
                        debug!("scanned '{scan_path}' for '{ev_path}'");

                        // Verified events refresh/analyze once Plex lists the part.
                        if verify_expectation.is_none() && (self.analyze || self.refresh) {
                            match self.search_items(&ev_path, true).await {
                                Ok(items) => {
                                    if items.is_empty() {
                                        trace!(
                                            "failed to find items for file: '{}', leaving at scan",
                                            ev_path
                                        );

                                        // scan succeeded, no items to refresh/analyze
                                    } else {
                                        trace!("found items for file '{}'", ev_path);

                                        if !self
                                            .refresh_and_analyze(items, &mut processed_items)
                                            .await
                                        {
                                            *succeeded_entry = false;
                                        }
                                    }
                                }
                                Err(e) => {
                                    error!("failed to get items for '{}': {:?}", ev_path, e);
                                    *succeeded_entry = false;
                                }
                            };
                        }
                    }
                    Err(e) => {
                        error!("failed to scan '{scan_path}' for '{ev_path}': {e}");
                        *succeeded_entry = false;
                    }
                }
            }
        }

        let mut deferred = HashSet::new();
        // Real failures so far (scan, lookup, refresh) and cleanup errors are never
        // deferred, even if another library of the same event is busy.
        let mut hard_failed: HashSet<String> = succeeded
            .iter()
            .filter(|(_, ok)| !**ok)
            .map(|(id, _)| id.clone())
            .collect();
        for (key, cleanup) in cleanups {
            let result = if cleanup.scan_failed {
                Err(anyhow::anyhow!("a scan failed for this library"))
            } else if cleanup.busy && cleanup.all_deferrable {
                // Waiting out a long refresh would block the runner for minutes and
                // fail events that can be deferred instead. Defer them so the trash
                // is emptied once the library is idle.
                warn!(
                    "Plex is busy refreshing a library; deferring {} event(s) and the trash cleanup of library '{key}' without spending a retry",
                    cleanup.event_ids.len()
                );
                for id in cleanup.event_ids {
                    succeeded.insert(id.clone(), false);
                    deferred.insert(id);
                }
                continue;
            } else {
                self.empty_library_trash(&key, cleanup.scanned_at).await
            };

            match result {
                Ok(true) => debug!("emptied trash for library '{key}'"),
                Ok(false) => warn!("skipped trash for library '{key}': Plex did not report a scan"),
                Err(e) => {
                    error!("failed to empty trash for library '{key}': {e:#}");
                    for id in cleanup.event_ids {
                        succeeded.insert(id.clone(), false);
                        hard_failed.insert(id);
                    }
                }
            }
        }

        // Only verify events whose scan (and cleanup) succeeded; the rest already retry.
        verifications.retain(|item| succeeded.get(&item.id).copied().unwrap_or(false));
        if !verifications.is_empty() {
            self.verify_events(verifications, &busy_before, &mut succeeded, &mut deferred)
                .await;
        }

        Ok(PlexOutcome {
            succeeded: succeeded
                .iter()
                .filter(|(_, v)| **v)
                .map(|(k, _)| k.clone())
                .collect(),
            // Only events whose sole failure was the busy library.
            deferred: deferred
                .into_iter()
                .filter(|id| succeeded.get(id) == Some(&false) && !hard_failed.contains(id))
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_plex() -> Plex {
        Plex {
            url: String::new(),
            token: String::new(),
            refresh: false,
            analyze: false,
            empty_trash: false,
            rewrite: None,
            filter: PathFilter::default(),
            request: Request::default(),
            verify: Verify::default(),
        }
    }

    #[test]
    fn test_get_search_term() {
        let plex = test_plex();

        // Test with a path that has a file name and season directory
        let path = "/media/TV Shows/Breaking Bad/Season 1/S01E01.mkv";
        assert_eq!(plex.get_search_term(path).unwrap(), "Breaking Bad");

        // Test with a path that has parentheses and brackets
        let path = "/media/Movies/The Matrix (1999) [1080p]/matrix.mkv";
        assert_eq!(plex.get_search_term(path).unwrap(), "The Matrix");

        // Test with a simple path
        let path = "/media/Movies/Inception/inception.mkv";
        assert_eq!(plex.get_search_term(path).unwrap(), "Inception");

        // Test with a directory path
        let path = "/media/TV Shows/Game of Thrones/Season 2";
        assert_eq!(plex.get_search_term(path).unwrap(), "Game of Thrones");

        // Test with no directory path
        let path = "/media/TV Shows/Game of Thrones";
        assert_eq!(plex.get_search_term(path).unwrap(), "Game of Thrones");

        // Test with multiple levels of season directories
        let path = "/media/TV Shows/Doctor Who/Season 10/Season 10 Part 2/S10E12.mkv";
        assert_eq!(plex.get_search_term(path).unwrap(), "Doctor Who");
    }

    #[test]
    fn test_get_library() {
        let plex = Plex {
            url: String::new(),
            token: String::new(),
            refresh: false,
            analyze: false,
            empty_trash: false,
            rewrite: None,
            filter: PathFilter::default(),
            request: Request::default(),
            verify: Verify::default(),
        };

        let libraries = [Library {
            title: "Movies".to_string(),
            key: "library_key_movies".to_string(),
            refreshing: None,
            kind: None,
            scanned_at: None,
            location: vec![Location {
                path: "/media/movies".to_string(),
            }],
        }];

        let path = "/media/movies/Inception.mkv";
        let libraries = plex.get_libraries(&libraries, path);
        assert!(libraries[0].key == "library_key_movies");

        let nested_libraries = [
            Library {
                title: "Movies".to_string(),
                key: "library_key_movies".to_string(),
                refreshing: None,
                kind: None,
                scanned_at: None,
                location: vec![Location {
                    path: "/media/movies".to_string(),
                }],
            },
            Library {
                title: "Movies".to_string(),
                key: "library_key_movies_4k".to_string(),
                refreshing: None,
                kind: None,
                scanned_at: None,
                location: vec![Location {
                    path: "/media/movies/4k".to_string(),
                }],
            },
        ];

        let path = "/media/movies/4k/Inception.mkv";

        let libraries = plex.get_libraries(&nested_libraries, path);
        assert!(libraries[0].key == "library_key_movies_4k");
        assert!(libraries[1].key == "library_key_movies");
    }

    #[test]
    fn windows_library_matching_prefers_the_most_specific_location() {
        let libraries = [
            Library {
                title: "Movies".to_string(),
                key: "movies".to_string(),
                refreshing: None,
                kind: None,
                scanned_at: None,
                location: vec![Location {
                    path: r"\\server\media".to_string(),
                }],
            },
            Library {
                title: "4K Movies".to_string(),
                key: "movies-4k".to_string(),
                refreshing: None,
                kind: None,
                scanned_at: None,
                location: vec![Location {
                    path: r"\\SERVER\MEDIA\4K".to_string(),
                }],
            },
        ];

        let matches = test_plex().get_libraries(&libraries, r"\\server\media\4k\Film\Film.mkv");

        assert_eq!(
            matches
                .iter()
                .map(|library| library.key.as_str())
                .collect::<Vec<_>>(),
            ["movies-4k", "movies"]
        );
    }

    #[test]
    fn unc_file_produces_a_non_empty_scan_directory_in_original_syntax() {
        assert_eq!(
            scan_directory(r"\\server\media\TV\Show\Season 1\S01E01.mkv"),
            r"\\server\media\TV\Show\Season 1"
        );
    }

    fn library_at(locations: &[&str]) -> Library {
        Library {
            title: "TV".to_string(),
            key: "1".to_string(),
            refreshing: Some(false),
            kind: Some("show".to_string()),
            scanned_at: None,
            location: locations
                .iter()
                .map(|path| Location {
                    path: (*path).to_string(),
                })
                .collect(),
        }
    }

    #[test]
    fn remove_scans_the_top_level_folder_under_the_library_location() {
        let tv = library_at(&["/data", "/media/tv"]);
        for (path, expected) in [
            ("/media/tv/Show/Season 01/S01E01.mkv", "/media/tv/Show"),
            ("/media/tv/Show/Season 01", "/media/tv/Show"),
            ("/media/tv/Mr. Robot/Season 1", "/media/tv/Mr. Robot"),
            // One level below the location keeps the legacy directory.
            ("/media/tv/Show", "/media/tv/Show"),
            // Dotted folders directly under the location scan themselves.
            ("/media/tv/Mr. Robot", "/media/tv/Mr. Robot"),
            ("/media/tv/Dr. No (1962)", "/media/tv/Dr. No (1962)"),
            ("/media/tv/Mr. Robot/", "/media/tv/Mr. Robot"),
            ("/media/tv/.hidden", "/media/tv/.hidden"),
            // Anything shaped like a file directly under the location scans the
            // location: listed or not, and ambiguous scene-style names.
            ("/media/tv/Film.2020.MKV", "/media/tv"),
            ("/media/tv/Film.2020.en.srt", "/media/tv"),
            ("/media/tv/clip.m2v", "/media/tv"),
            ("/media/tv/track.flac", "/media/tv"),
            ("/media/tv/Show.Name.S01", "/media/tv"),
            // `..` falls back instead of naming the wrong show folder.
            ("/media/tv/Show/../Other/e.mkv", "/media/tv/Show/../Other"),
            ("/media/tv/file.mkv", "/media/tv"),
            ("/media/tv", "/media/tv"),
        ] {
            assert_eq!(remove_scan_directory(path, &tv), expected, "{path}");
        }
        // Most specific location wins; trailing separators on locations are fine.
        let nested = library_at(&["/media/", "/media/tv/"]);
        assert_eq!(
            remove_scan_directory("/media/tv/Show/Season 01/e.mkv", &nested),
            "/media/tv/Show"
        );
    }

    #[test]
    fn windows_remove_scan_keeps_the_original_syntax() {
        let unc = library_at(&[r"\\server\media\TV"]);
        assert_eq!(
            remove_scan_directory(r"\\server\media\TV\Show\Season 1\S01E01.mkv", &unc),
            r"\\server\media\TV\Show"
        );
        assert_eq!(
            remove_scan_directory(r"\\server\media\TV\Dr. No (1962)", &unc),
            r"\\server\media\TV\Dr. No (1962)"
        );
        let drive = library_at(&[r"D:\TV Shows"]);
        assert_eq!(
            remove_scan_directory(r"D:\TV Shows\Mr. Robot\", &drive),
            r"D:\TV Shows\Mr. Robot"
        );
        assert_eq!(
            remove_scan_directory(r"d:\tv shows\Breaking Bad\Season 1\e.mkv", &drive),
            r"d:\tv shows\Breaking Bad"
        );
    }

    #[test]
    fn windows_search_term_skips_season_components() {
        assert_eq!(
            test_plex()
                .get_search_term(r"D:\TV Shows\Breaking Bad\Season 1\S01E01.mkv")
                .unwrap(),
            "Breaking Bad"
        );
    }

    #[test]
    fn windows_media_matching_uses_runtime_case_and_boundaries() {
        assert!(path_matches(
            r"D:\MEDIA\Movies\Film\Film.mkv",
            r"d:\media\movies\film\film.MKV"
        ));
        assert!(path_matches(
            r"\\server\media\Shows\Show\Episode.mkv",
            r"\\SERVER\MEDIA\SHOWS\SHOW"
        ));
        assert!(!path_matches(
            r"\\server\media-archive\Film.mkv",
            r"\\server\media"
        ));
    }

    #[test]
    fn unix_search_term_without_a_non_season_parent_uses_the_directory_name() {
        assert_eq!(
            test_plex().get_search_term("/Season 1/file.mkv").unwrap(),
            "Season 1"
        );
    }

    #[test]
    fn windows_search_term_without_a_non_season_parent_uses_the_directory_name() {
        assert_eq!(
            test_plex()
                .get_search_term(r"D:\Season 1\S01E01.mkv")
                .unwrap(),
            "Season 1"
        );

        // Same fallback, but called directly on the Season directory rather
        // than a file within it: `parent_or_self` takes its other branch
        // (`is_file()` is false, so the source is used unchanged) and must
        // still resolve to the directory name.
        assert_eq!(
            test_plex().get_search_term(r"D:\Season 1").unwrap(),
            "Season 1"
        );
    }
}
