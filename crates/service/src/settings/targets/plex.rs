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
/// - an `add` event succeeds once Plex lists a live part at the exact path. If a part
///   was already listed there before the scan (same-path upgrade), its size must change
///   or Plex must be seen updating the library first;
/// - a `remove` event records the Plex items listing the path (or anything under the
///   directory) before the scan and succeeds once none of them still does, checked by
///   item key so a title search miss cannot pass it. Plex must drop missing parts: keep
///   its default "empty trash automatically after every scan" or set `empty_trash`.
///   If Plex lists nothing for the path before the scan there is nothing to verify;
/// - unreconciled events fail so the runner retries them and re-issues the scan. Size
///   `opts.max_retries` for how long Plex may stay busy (the backoff doubles per retry);
/// - events with an unknown intent keep the scan-only behaviour.
///
/// Verified add events run `refresh`/`analyze` only after Plex lists the part; verified
/// remove events skip them.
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
}

impl Default for Verify {
    fn default() -> Self {
        Self {
            enabled: false,
            timeout: 30,
            interval: 2,
        }
    }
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
    libraries: Vec<String>,
    /// Remove: keys of live items that listed the path before the scan.
    stale_keys: Vec<String>,
    /// Add: sizes of parts already listed at the path before the scan.
    previous_sizes: Option<Vec<Option<i64>>>,
}

/// Search candidates (items with media and episodes of matched shows) per term.
type SearchCache = HashMap<String, Vec<Metadata>>;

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
    #[serde(rename = "scannedAt")]
    scanned_at: Option<u64>,
    #[serde(rename = "Location")]
    location: Vec<Location>,
}

struct LibraryCleanup {
    scanned_at: Option<u64>,
    event_ids: HashSet<String>,
    scan_failed: bool,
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

fn clean_search_term(term: &str) -> String {
    term.split_whitespace()
        .filter(|part| {
            ["(", ")", "[", "]", "{", "}"]
                .iter()
                .all(|character| !part.contains(character))
        })
        .collect::<Vec<_>>()
        .join(" ")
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

        let url = get_url(&self.url)?.join(&format!("{key}/allLeaves"))?;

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

    /// Search results for `term`, with shows expanded to their episodes. Cached so a
    /// batch (e.g. a season pack) issues one search and one `allLeaves` per show.
    async fn search_candidates(
        &self,
        term: &str,
        cache: &mut SearchCache,
    ) -> anyhow::Result<Vec<Metadata>> {
        if let Some(candidates) = cache.get(term) {
            return Ok(candidates.clone());
        }

        let client = self.get_client()?;
        let mut url = get_url(&self.url)?.join("library/search")?;
        url.query_pairs_mut()
            .append_pair("includeCollections", "1")
            .append_pair("includeExternalMedia", "1")
            .append_pair("searchTypes", "movies,people,tv")
            .append_pair("limit", "100")
            .append_pair("query", term);

        let res = client.get(url).perform().await?;
        let lib: SearchLibraryResponse = res.json().await?;

        let mut candidates = vec![];
        for item in lib
            .media_container
            .search_result
            .into_iter()
            .filter_map(|result| result.metadata)
        {
            if item.t == "show" {
                let episodes = self.get_episodes(&item.key).await?;
                candidates.extend(episodes.media_container.metadata.unwrap_or_default());
            } else if item.media.is_some() {
                candidates.push(item);
            }
        }

        cache.insert(term.to_string(), candidates.clone());
        Ok(candidates)
    }

    /// Live items with a part matching `path`, trying each term in order. With
    /// `shrink` each term is shortened word by word until something matches.
    async fn find_live_items(
        &self,
        path: &str,
        terms: &[String],
        shrink: bool,
        matcher: fn(&str, &str) -> bool,
        cache: &mut SearchCache,
    ) -> anyhow::Result<Vec<Metadata>> {
        for term in terms {
            let mut term = term.clone();

            while !term.is_empty() {
                let mut matched = self
                    .search_candidates(&term, cache)
                    .await?
                    .into_iter()
                    .filter(|item| {
                        live_matching_parts(std::slice::from_ref(item), path, matcher)
                            .next()
                            .is_some()
                    })
                    .collect::<Vec<_>>();

                if !matched.is_empty() {
                    matched.sort_by(|a, b| a.key.cmp(&b.key));
                    matched.dedup_by(|a, b| a.key == b.key);
                    return Ok(matched);
                }

                if !shrink {
                    break;
                }

                let mut words = term.split_whitespace().collect::<Vec<_>>();
                words.pop();
                term = words.join(" ");
            }
        }

        Ok(vec![])
    }

    /// Search terms for a removed path. The path may be a directory whose name looks
    /// like a file (`/tv/Mr. Robot`), so its own last component is tried as well.
    fn remove_search_terms(&self, path: &str) -> anyhow::Result<Vec<String>> {
        let mut terms = vec![self.get_search_term(path)?];
        if let Some(last) = RuntimePath::new(path).normal_components().last() {
            let term = clean_search_term(last);
            if !term.is_empty() && !terms.contains(&term) {
                terms.push(term);
            }
        }
        Ok(terms)
    }

    /// Records what Plex lists for the path before scanning.
    async fn prepare_verification(
        &self,
        ev_id: &str,
        path: &str,
        expectation: Expectation,
        libraries: Vec<String>,
        cache: &mut SearchCache,
    ) -> anyhow::Result<Option<PendingVerification>> {
        let mut pending = PendingVerification {
            id: ev_id.to_string(),
            path: path.to_string(),
            expectation,
            libraries,
            stale_keys: vec![],
            previous_sizes: None,
        };

        match expectation {
            Expectation::Absent => {
                let terms = self.remove_search_terms(path)?;
                let items = self
                    .find_live_items(path, &terms, true, part_under, cache)
                    .await?;
                if items.is_empty() {
                    debug!("Plex lists nothing for removed '{path}'; nothing to verify");
                    return Ok(None);
                }
                pending.stale_keys = items.into_iter().map(|item| item.key).collect();
            }
            Expectation::Present => {
                let terms = [self.get_search_term(path)?];
                let items = self
                    .find_live_items(path, &terms, false, path_matches, cache)
                    .await?;
                if !items.is_empty() {
                    pending.previous_sizes = Some(sorted_sizes(live_matching_parts(
                        &items,
                        path,
                        path_matches,
                    )));
                }
            }
        }

        Ok(Some(pending))
    }

    /// Whether the item at `key` still lists a live part at/under `path`.
    async fn item_lists_path(&self, key: &str, path: &str) -> anyhow::Result<bool> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(key)?;

        let res = client.get(url.clone()).send().await?;
        if res.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        let res = res
            .error_for_status()
            .with_context(|| format!("failed to get {url}"))?;

        let lib: LibraryResponse = res.json().await?;
        let items = lib.media_container.metadata.unwrap_or_default();
        let listed = live_matching_parts(&items, path, part_under)
            .next()
            .is_some();
        Ok(listed)
    }

    /// Checks whether Plex reflects the expectation. Returns the live matching items
    /// (empty for removes) when reconciled.
    async fn check_reconciled(
        &self,
        item: &mut PendingVerification,
        final_round: bool,
        scan_observed: bool,
        cache: &mut SearchCache,
    ) -> anyhow::Result<Option<Vec<Metadata>>> {
        match item.expectation {
            Expectation::Absent => {
                while let Some(key) = item.stale_keys.first().cloned() {
                    if self.item_lists_path(&key, &item.path).await? {
                        return Ok(None);
                    }
                    item.stale_keys.remove(0);
                }
                Ok(Some(vec![]))
            }
            Expectation::Present => {
                let terms = [self.get_search_term(&item.path)?];
                let items = self
                    .find_live_items(&item.path, &terms, final_round, path_matches, cache)
                    .await?;
                if items.is_empty() {
                    return Ok(None);
                }

                let changed = match &item.previous_sizes {
                    None => true,
                    Some(previous) => {
                        scan_observed
                            || sorted_sizes(live_matching_parts(&items, &item.path, path_matches))
                                != *previous
                    }
                };

                Ok(changed.then_some(items))
            }
        }
    }

    async fn verify_events(
        &self,
        mut pending: Vec<PendingVerification>,
        succeeded: &mut HashMap<String, bool>,
    ) {
        let timeout = std::time::Duration::from_secs(self.verify.timeout);
        let interval = std::time::Duration::from_secs(self.verify.interval.max(1));
        let deadline = tokio::time::Instant::now() + timeout;
        // Bounds a slow final round so a large batch cannot stall the runner.
        let hard_deadline = deadline + timeout.max(std::time::Duration::from_secs(10));
        let mut observed_updating: HashSet<String> = HashSet::new();

        loop {
            let final_round = tokio::time::Instant::now() >= deadline;

            let refreshing: HashSet<String> = match self.libraries().await {
                Ok(libraries) => libraries
                    .into_iter()
                    .filter(|library| library.refreshing == Some(true))
                    .map(|library| library.key)
                    .collect(),
                Err(e) => {
                    warn!("failed to get Plex library status while verifying: {e:#}");
                    HashSet::new()
                }
            };
            observed_updating.extend(refreshing.iter().cloned());

            let mut cache = SearchCache::new();
            let mut still_pending = vec![];

            for mut item in pending {
                // Results cannot have changed while the section is still updating;
                // the final round checks regardless.
                if tokio::time::Instant::now() >= hard_deadline
                    || (!final_round && item.libraries.iter().any(|key| refreshing.contains(key)))
                {
                    still_pending.push(item);
                    continue;
                }

                let scan_observed = item
                    .libraries
                    .iter()
                    .any(|key| observed_updating.contains(key));

                match self
                    .check_reconciled(&mut item, final_round, scan_observed, &mut cache)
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
            warn!(
                "Plex has not reconciled {:?} for '{}' within {}s; will retry",
                item.expectation, item.path, self.verify.timeout
            );
            succeeded.insert(item.id, false);
        }
    }

    async fn refresh_item(&self, key: &str) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("{key}/refresh"))?;

        client.put(url).perform().await.map(|_| ())
    }

    async fn analyze_item(&self, key: &str) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let url = get_url(&self.url)?.join(&format!("{key}/analyze"))?;

        client.put(url).perform().await.map(|_| ())
    }

    async fn scan(&self, ev: &ScanEvent, library: &Library) -> anyhow::Result<()> {
        let client = self.get_client()?;
        let mut url =
            get_url(&self.url)?.join(&format!("library/sections/{}/refresh", library.key))?;

        let ev_path = ev.get_path(&self.rewrite);
        url.query_pairs_mut()
            .append_pair("path", scan_directory(&ev_path));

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
        let libraries = self.libraries().await.context("failed to get libraries")?;

        let mut succeeded: HashMap<String, bool> = HashMap::new();
        let mut cleanups: HashMap<String, LibraryCleanup> = HashMap::new();
        let mut verifications: Vec<PendingVerification> = vec![];
        let mut prepare_cache = SearchCache::new();

        for ev in evs {
            let succeeded_entry = succeeded.entry(ev.id.clone()).or_insert(true);

            let ev_path = ev.get_path(&self.rewrite);
            let matched_libraries = self.get_libraries(&libraries, &ev_path);

            if matched_libraries.is_empty() {
                error!("no matching library for {ev_path}");

                *succeeded_entry = false;

                continue;
            }

            let verify_expectation = if self.verify.enabled {
                expectation(ev)
            } else {
                None
            };

            if let Some(expectation) = verify_expectation {
                let library_keys = matched_libraries
                    .iter()
                    .map(|library| library.key.clone())
                    .collect();
                match self
                    .prepare_verification(
                        &ev.id,
                        &ev_path,
                        expectation,
                        library_keys,
                        &mut prepare_cache,
                    )
                    .await
                {
                    Ok(Some(pending)) => verifications.push(pending),
                    Ok(None) => {}
                    Err(e) => {
                        error!("failed to read Plex state before scanning '{ev_path}': {e:#}");
                        *succeeded_entry = false;
                        continue;
                    }
                }
            }

            let mut processed_items = HashSet::new();

            for library in matched_libraries {
                trace!("found library '{}' for {ev_path}", library.title);

                let scan_result = self.scan(ev, &library).await;
                if self.empty_trash {
                    let cleanup =
                        cleanups
                            .entry(library.key.clone())
                            .or_insert_with(|| LibraryCleanup {
                                scanned_at: library.scanned_at,
                                event_ids: HashSet::new(),
                                scan_failed: false,
                            });
                    cleanup.event_ids.insert(ev.id.clone());
                    cleanup.scan_failed |= scan_result.is_err();
                }

                match scan_result {
                    Ok(()) => {
                        debug!("scanned '{}'", ev_path);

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
                        error!("failed to scan file '{}': {}", ev_path, e);
                        *succeeded_entry = false;
                    }
                }
            }
        }

        for (key, cleanup) in cleanups {
            let result = if cleanup.scan_failed {
                Err(anyhow::anyhow!("a scan failed for this library"))
            } else {
                self.empty_library_trash(&key, cleanup.scanned_at).await
            };

            match result {
                Ok(true) => debug!("emptied trash for library '{key}'"),
                Ok(false) => warn!("skipped trash for library '{key}': Plex did not report a scan"),
                Err(e) => {
                    error!("failed to empty trash for library '{key}': {e:#}");
                    for id in cleanup.event_ids {
                        succeeded.insert(id, false);
                    }
                }
            }
        }

        // Only verify events whose scan (and cleanup) succeeded; the rest already retry.
        verifications.retain(|item| succeeded.get(&item.id).copied().unwrap_or(false));
        if !verifications.is_empty() {
            self.verify_events(verifications, &mut succeeded).await;
        }

        Ok(succeeded
            .into_iter()
            .filter_map(|(k, v)| if v { Some(k) } else { None })
            .collect())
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
                scanned_at: None,
                location: vec![Location {
                    path: "/media/movies".to_string(),
                }],
            },
            Library {
                title: "Movies".to_string(),
                key: "library_key_movies_4k".to_string(),
                refreshing: None,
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
                scanned_at: None,
                location: vec![Location {
                    path: r"\\server\media".to_string(),
                }],
            },
            Library {
                title: "4K Movies".to_string(),
                key: "movies-4k".to_string(),
                refreshing: None,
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
