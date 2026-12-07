//! Push job — active sender. Each cycle, for every configured filesystem:
//! list local matching snapshots, ask the receiver via the SSH control
//! channel what it has, intersect by GUID, then open a recv channel and
//! pipe `zfs send`'s stdout into it.
//!
//! The planner (`plan`) is pure; `step` executes one planned send over
//! `peer::PeerLink`; `holds` owns the step holds and the cursor
//! bookmark; `limiter` is the shared token bucket. This file is the job
//! itself: scheduling, target selection and status.
//!
//! Holds and cursor bookmarks (ARCHITECTURE.md "Holds and replication
//! cursor"):
//!
//!   - Step hold tag `arctern_step_J_<jobname>_P_<peer>` is placed on
//!     the `to` snapshot (and the `from` snapshot of an incremental)
//!     before the send begins. On success the tag is swept from every
//!     filtered snapshot of the dataset; on failure it stays so a retry
//!     can find the snapshot regardless of intervening prune.
//!   - Cursor bookmark `<dataset>#arctern_cursor_G_<guid>_J_<job>_P_<peer>`
//!     is created from the new `to` snapshot on success; previous
//!     cursors (same job/peer suffix, different GUID) are destroyed
//!     after the new one lands, so the transition is crash-safe.
//!     When sender and receiver share no common snapshot, the planner
//!     falls back to an incremental send based on any bookmark whose
//!     GUID the receiver still has (see `plan::apply_bookmark_fallback`).

mod holds;
mod limiter;
pub mod plan;
mod step;

pub use plan::{CompiledFilter, PlanError};
pub use step::StepError;

use std::collections::{BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use arctern_api::{
    JobStatus, PushJobStatus, RunStatus, TargetStatus, TransferInfo, TransferKind, TransferPhase,
};
use arctern_config::{PeerConfig, PeerMode, PushJobConfig};
use arctern_transport::regex;
use time::OffsetDateTime;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span, warn};
use zfskit::ZfsError;
use zfskit::runner::CommandRunner;

use super::{ControlOutcome, Job, JobContext, PeriodicStatus, PushRequestError};
use crate::peer::state::PeersState;
use crate::peer::{PeerLink, RpcError};
use limiter::RateLimiter;
use plan::{SnapshotPlan, build_send_args, plan_one_filesystem};
use step::{StepCtx, run_one_filesystem};

/// One thing that went wrong in a push cycle. Per-peer attempts collect
/// these; the run's error message is all of them joined.
#[derive(Debug, thiserror::Error)]
pub enum CycleError {
    #[error("cancelled")]
    Cancelled,
    #[error("plan {dataset}: {source}")]
    Plan {
        dataset: String,
        #[source]
        source: PlanError,
    },
    #[error("discard partial receive {target}: {source}")]
    DiscardPartial {
        target: String,
        #[source]
        source: RpcError,
    },
    #[error("execute {dataset}: {source}")]
    Step {
        dataset: String,
        #[source]
        source: StepError,
    },
    #[error("list datasets: {0}")]
    ListDatasets(#[source] ZfsError),
    /// The ancestor's first full send failed this cycle. Receiving the
    /// descendant would create the ancestor as a placeholder that its
    /// own full stream can then never land on.
    #[error("{dataset}: skipped, the first full send of {ancestor} failed this cycle")]
    AncestorFailed { dataset: String, ancestor: String },
    #[error("manual push to {peer:?}: peer not connected")]
    PeerNotConnected { peer: String },
    #[error(
        "auto target {peer:?} has no auto-eligible route and last successful sync is {hours}h old"
    )]
    AutoTargetStale { peer: String, hours: i64 },
    #[error("auto target {peer:?} has never synced: {reason}")]
    AutoTargetNeverSynced { peer: String, reason: BlockedReason },
    /// Counting this attempt as a sync painted the target "synced" and
    /// moved its schedule on although nothing had ever been replicated.
    #[error("{}", nothing_to_replicate_message(.filesystems, .filter))]
    NothingToReplicate { filesystems: usize, filter: String },
}

fn nothing_to_replicate_message(filesystems: &usize, filter: &str) -> String {
    if *filesystems == 0 {
        "nothing to replicate: the filesystem filter matches no dataset".to_string()
    } else {
        format!(
            "nothing to replicate: none of the {filesystems} filesystem(s) has a snapshot \
             matching {filter:?}; a snap job must create snapshots with the prefix this job \
             filters on"
        )
    }
}

/// Why an auto target is not being replicated to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockedReason {
    NotConnected,
    ManualRoute,
}

impl std::fmt::Display for BlockedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BlockedReason::NotConnected => "peer not connected",
            BlockedReason::ManualRoute => "the active route is manual-only",
        })
    }
}

impl CycleError {
    fn is_cancelled(&self) -> bool {
        matches!(
            self,
            CycleError::Cancelled
                | CycleError::Step {
                    source: StepError::Cancelled,
                    ..
                }
        )
    }

    fn blocked_peer(&self) -> Option<&str> {
        match self {
            CycleError::AutoTargetStale { peer, .. }
            | CycleError::AutoTargetNeverSynced { peer, .. } => Some(peer),
            _ => None,
        }
    }
}

/// The error for an auto target that is blocked this wake, if any. Age
/// is measured from the real last success: the schedule anchor is the
/// Stop time after an operator Stop, which made a long-stale target
/// look fresh.
fn blocked_target_error(
    peer: &str,
    reason: BlockedReason,
    last_success: Option<i64>,
    cadence: i64,
    now: i64,
) -> Option<CycleError> {
    match last_success {
        None => Some(CycleError::AutoTargetNeverSynced {
            peer: peer.to_string(),
            reason,
        }),
        Some(ts) if now - ts > cadence.saturating_mul(3) => Some(CycleError::AutoTargetStale {
            peer: peer.to_string(),
            hours: (now - ts) / 3600,
        }),
        Some(_) => None,
    }
}

/// The blocked auto targets an earlier cycle already recorded. Every
/// failed reconnect attempt wakes the job, so recording the same
/// blocked target each time wrote an error run about once a minute.
#[derive(Default)]
struct ReportedBlocked(Mutex<BTreeSet<String>>);

impl ReportedBlocked {
    /// Remember the targets blocked this wake, forgetting the others so
    /// a later episode is reported again. True if any is newly blocked.
    fn remember(&self, errors: &[CycleError]) -> bool {
        let now: BTreeSet<String> = errors
            .iter()
            .filter_map(CycleError::blocked_peer)
            .map(str::to_string)
            .collect();
        let mut reported = self.0.lock().unwrap();
        let fresh = !now.is_subset(&reported);
        *reported = now;
        fresh
    }
}

/// Whether a wake records no cycle: nothing was selected and every
/// error is a blocked target an earlier cycle already recorded. The
/// first wake of an episode still records one failed cycle, so the
/// history shows when it began.
fn is_idle_wake(nothing_selected: bool, newly_blocked: bool, errors: &[CycleError]) -> bool {
    nothing_selected && !newly_blocked && errors.iter().all(|e| e.blocked_peer().is_some())
}

/// The verdict for a peer attempt in which no filesystem failed: if not
/// one had a snapshot the job's filter accepts, nothing could have been
/// sent. A cancelled attempt or one with errors is already explained.
fn nothing_to_replicate(
    considered: usize,
    without_snapshots: usize,
    cancelled: bool,
    errors: &[CycleError],
    filter: &str,
) -> Option<CycleError> {
    (!cancelled && errors.is_empty() && without_snapshots == considered).then(|| {
        CycleError::NothingToReplicate {
            filesystems: considered,
            filter: filter.to_string(),
        }
    })
}

/// Latches the datasets that have no snapshot matching the job's filter
/// while others do, so the warning is emitted on change instead of
/// every cycle, as `UnmatchedFilters` does for filesystem filters.
#[derive(Default)]
struct UnsnapshottedDatasets(Mutex<Vec<String>>);

impl UnsnapshottedDatasets {
    fn take_change(&self, mut current: Vec<String>) -> Option<Vec<String>> {
        current.sort();
        let mut previous = self.0.lock().unwrap();
        if *previous == current {
            return None;
        }
        *previous = current.clone();
        Some(current)
    }

    fn report(&self, job: &str, current: Vec<String>) {
        let Some(current) = self.take_change(current) else {
            return;
        };
        if current.is_empty() {
            tracing::info!(job = %job, "every replicated filesystem has a matching snapshot again");
        } else {
            warn!(
                job = %job,
                filesystems = %current.join(", "),
                "filesystems have no snapshot matching the job's snapshot filter; nothing is sent for them"
            );
        }
    }
}

fn join_errors(errors: &[CycleError]) -> String {
    errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// Per-peer scheduling anchor plus the most recent attempt shown in the UI.
#[derive(Debug, Clone, Default)]
struct PeerOutcome {
    last_success: Option<i64>,
    last_attempt: Option<i64>,
    outcome: Option<RunStatus>,
    message: Option<String>,
}

/// One peer's attempt, as recorded in `push_syncs` and shown per target.
///
/// Cancellation wins over any accumulated messages: calling a cancelled
/// step a failure is how a routine `systemctl restart` painted the job
/// red. `cancelled` covers the case where the token fired between
/// steps, so no step got to report it. A clean dry run is `DryRun`, not
/// `Ok`: `Ok` becomes `last_success_at`, which drives the auto schedule,
/// and a plan-only cycle has replicated nothing.
///
/// Every cut reads as `Cancelled` here; what fired the token is the
/// job's knowledge, and `PushJob::cut_short_as` narrows it.
fn classify_peer_attempt(
    cancelled: bool,
    dry_run: bool,
    errors: &[CycleError],
) -> (RunStatus, Option<String>) {
    if cancelled || errors.iter().any(CycleError::is_cancelled) {
        (RunStatus::Cancelled, None)
    } else if errors.is_empty() {
        (
            if dry_run {
                RunStatus::DryRun
            } else {
                RunStatus::Ok
            },
            None,
        )
    } else {
        (RunStatus::Error, Some(join_errors(errors)))
    }
}

/// Group dataset paths by depth, shallowest first, keeping the input
/// order within a level. Every ancestor of a path sits in an earlier
/// level, so running the levels in sequence replicates parents before
/// children whatever the concurrency within a level.
fn depth_levels(paths: &[String]) -> Vec<Vec<&str>> {
    let mut levels: std::collections::BTreeMap<usize, Vec<&str>> = Default::default();
    for p in paths {
        levels
            .entry(p.matches('/').count())
            .or_default()
            .push(p.as_str());
    }
    levels.into_values().collect()
}

fn is_ancestor(ancestor: &str, path: &str) -> bool {
    path.len() > ancestor.len()
        && path.starts_with(ancestor)
        && path.as_bytes()[ancestor.len()] == b'/'
}

/// Safety-net poll when nothing is due and no signal arrives.
const FALLBACK_POLL: StdDuration = StdDuration::from_secs(15 * 60);
/// Retry cadence while a target is due but blocked (manual-only route
/// active / peer unreachable) — waking sooner would just spin.
const BLOCKED_RETRY: StdDuration = StdDuration::from_secs(5 * 60);

pub struct PushJob {
    config: PushJobConfig,
    /// Shared token bucket built from `bandwidth_limit`; all parallel
    /// sends of this job draw from the same bucket.
    limiter: Option<Arc<RateLimiter>>,
    /// Filesystems replicated concurrently per target peer.
    parallel: usize,
    /// `[[peers]]` entries for this job's targets (mode, auto_interval).
    peer_configs: Vec<PeerConfig>,
    filter: CompiledFilter,
    status: Mutex<PeriodicStatus>,
    wakeup: Arc<tokio::sync::Notify>,
    unmatched: crate::jobs::UnmatchedFilters,
    unsnapshotted: UnsnapshottedDatasets,
    reported_blocked: ReportedBlocked,
    /// Shared peers state, maintained by the reconnect tasks. None in
    /// unit tests without a network.
    peers: Option<PeersState>,
    /// In-flight transfer progress, mirrored into `status()`. Keyed by
    /// `peer:dataset` — one entry per parallel send slot.
    transfers: Arc<Mutex<HashMap<String, TransferInfo>>>,
    /// Pause = abort the current transfer (resumable) + suspend
    /// scheduled cycles until `resume`.
    paused: AtomicBool,
    /// Peers queued for a one-shot manual replication.
    manual_requests: Mutex<BTreeSet<String>>,
    /// Cancellation token of the currently running cycle (child of the
    /// job's own token), so cancel/pause can abort mid-transfer.
    cycle_cancel: Mutex<Option<CancellationToken>>,
    /// The running cycle was cut by an operator Stop. A pause or a
    /// daemon shutdown fires the same token but leaves this clear, which
    /// is how `cut_short_as` tells them apart. Written only while
    /// holding `cycle_cancel`.
    stop_requested: AtomicBool,
    /// Filesystems this cycle has not started yet. Cancelling is
    /// meaningful while any remain, even when every running slot has
    /// already handed off to `zfs recv`.
    queued_filesystems: AtomicUsize,
    /// Last known per-peer success and most recent attempt outcome.
    /// Seeded from SQLite on the first cycle, updated after every sync.
    peer_outcomes: Mutex<HashMap<String, PeerOutcome>>,
    outcomes_loaded: AtomicBool,
}

/// The whole cycle's verdict, across every selected peer.
enum CycleOutcome {
    Ok,
    Cancelled,
    Failed(Vec<CycleError>),
}

/// What one replication step did to the receiver.
enum StepOutcome {
    /// Receiver already holds the sender's head: nothing was sent.
    Done,
    /// The dataset has no snapshot matching the job's filter, so there
    /// is nothing it could send.
    NoSnapshots,
    /// A stream landed; the receiver may still be behind, re-plan.
    Advanced,
    Failed {
        error: CycleError,
        /// The failed plan was a first full send, so the target dataset
        /// still does not exist on the receiver.
        target_absent: bool,
    },
}

impl PushJob {
    pub fn new(
        config: PushJobConfig,
        peers: Option<PeersState>,
        all_peer_configs: &[PeerConfig],
    ) -> Result<Self, regex::Error> {
        let filter = CompiledFilter::from_config(config.snapshot_filter())?;
        // Validated at config load; a parse failure here is unreachable.
        let limiter = config
            .bandwidth_limit
            .as_deref()
            .and_then(|s| arctern_config::parse_bytes_per_sec(s).ok())
            .map(|rate| Arc::new(RateLimiter::new(rate)));
        let parallel = config.parallel.unwrap_or(1).clamp(1, 4) as usize;
        let peer_configs = all_peer_configs
            .iter()
            .filter(|p| config.targets.contains(&p.name))
            .cloned()
            .collect();
        Ok(Self {
            config,
            limiter,
            parallel,
            peer_configs,
            filter,
            status: Mutex::new(PeriodicStatus::default()),
            wakeup: Arc::new(tokio::sync::Notify::new()),
            unmatched: crate::jobs::UnmatchedFilters::default(),
            unsnapshotted: UnsnapshottedDatasets::default(),
            reported_blocked: ReportedBlocked::default(),
            peers,
            transfers: Arc::new(Mutex::new(HashMap::new())),
            paused: AtomicBool::new(false),
            manual_requests: Mutex::new(BTreeSet::new()),
            cycle_cancel: Mutex::new(None),
            stop_requested: AtomicBool::new(false),
            queued_filesystems: AtomicUsize::new(0),
            peer_outcomes: Mutex::new(HashMap::new()),
            outcomes_loaded: AtomicBool::new(false),
        })
    }

    fn peer_mode(&self, name: &str) -> PeerMode {
        self.peer_configs
            .iter()
            .find(|p| p.name == name)
            .map(|p| p.mode)
            .unwrap_or_default()
    }

    fn peer_auto_interval(&self, name: &str) -> Option<StdDuration> {
        self.peer_configs
            .iter()
            .find(|p| p.name == name)
            .and_then(|p| p.auto_interval)
    }

    /// The cadence a peer is scheduled on: its own `auto_interval`,
    /// else the job's `interval`, else the fallback poll.
    fn cadence_secs(&self, name: &str) -> i64 {
        self.peer_auto_interval(name)
            .or(self.config.interval)
            .unwrap_or(FALLBACK_POLL)
            .as_secs() as i64
    }

    /// An operator Stop suppresses the automatic retry for one cadence:
    /// the stop time becomes the anchor, while last_success stays the
    /// recovery point for incremental planning. Every other outcome,
    /// `Interrupted` included, anchors on last_success, so a transfer
    /// cut by a pause or a daemon shutdown is due again as soon as the
    /// job runs.
    fn peer_schedule_anchor(outcome: &PeerOutcome) -> Option<i64> {
        if outcome.outcome == Some(RunStatus::Cancelled) {
            outcome.last_attempt
        } else {
            outcome.last_success
        }
    }

    /// Unix seconds at which an auto peer's next scheduled sync is due;
    /// 0, due at once, when it has no anchor. The scheduler and the
    /// status share this so the UI cannot drift from what runs.
    fn auto_due_at(&self, name: &str, outcome: Option<&PeerOutcome>) -> i64 {
        outcome
            .and_then(Self::peer_schedule_anchor)
            .map_or(0, |ts| ts.saturating_add(self.cadence_secs(name)))
    }

    /// What a cut-short attempt is recorded as. `Cancelled` is reserved
    /// for an operator Stop, because it postpones the target by a whole
    /// cadence. Pause and shutdown fire the same cycle token, and
    /// recording them as `Cancelled` too made `systemctl restart` in the
    /// middle of a daily push skip that day's backup, and made Resume
    /// wait a day instead of continuing the transfer.
    fn cut_short_as(&self, status: RunStatus) -> RunStatus {
        match status {
            RunStatus::Cancelled if !self.stop_requested.load(Ordering::Relaxed) => {
                RunStatus::Interrupted
            }
            other => other,
        }
    }

    /// Live link + active-route snapshot for one named target, if
    /// connected. The bool is the active route's `auto` eligibility.
    fn link_for(&self, name: &str) -> Option<(Arc<PeerLink>, String, bool)> {
        let entry = self.peers.as_ref()?.get(name)?;
        let link = entry.link.clone()?;
        let route = entry.active_route()?;
        Some((link, route.name.clone(), route.auto))
    }

    /// True while any target is connected — used only for the startup
    /// grace wait.
    fn any_link(&self) -> bool {
        let Some(peers) = self.peers.as_ref() else {
            return false;
        };
        self.config
            .targets
            .iter()
            .any(|name| peers.link(name).is_some())
    }

    fn record_cycle(&self, last_error: Option<String>, interval: StdDuration) {
        let mut s = self.status.lock().unwrap();
        let now = OffsetDateTime::now_utc();
        s.last_run = Some(now);
        s.next_run = Some(now + time::Duration::try_from(interval).unwrap_or(time::Duration::ZERO));
        s.last_error = last_error;
        s.running = false;
    }

    /// A tick where nothing was due. Only `next_run` moves: `last_run`
    /// keeps meaning "last cycle that actually replicated" and
    /// `last_error` must survive idle ticks.
    fn record_idle_tick(&self, interval: StdDuration) {
        let mut s = self.status.lock().unwrap();
        let now = OffsetDateTime::now_utc();
        s.next_run = Some(now + time::Duration::try_from(interval).unwrap_or(time::Duration::ZERO));
        s.running = false;
    }

    fn mark_running(&self) {
        self.status.lock().unwrap().running = true;
    }

    async fn expand_filesystems(
        &self,
        runner: &dyn CommandRunner,
    ) -> Result<Vec<String>, ZfsError> {
        let entries = crate::inventory::list_filesystems(runner, &self.config.filesystems).await?;
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        self.unmatched
            .report(&self.config.name, &self.config.filesystems, &names);
        Ok(
            arctern_config::filter::resolve_all(&self.config.filesystems, &names)
                .into_iter()
                .map(str::to_string)
                .collect(),
        )
    }

    /// Seed the per-peer outcome cache from SQLite once per process. A
    /// failed query leaves the flag clear so the next cycle retries:
    /// marking it loaded on failure made every auto target look like it
    /// had never synced until the daemon restarted.
    async fn ensure_outcomes_loaded(&self, ctx: &JobContext) {
        if self.outcomes_loaded.load(Ordering::Relaxed) {
            return;
        }
        let Some(pool) = ctx.state.as_ref() else {
            self.outcomes_loaded.store(true, Ordering::Relaxed);
            return;
        };
        match crate::state::push_syncs::for_job(pool, &self.config.name).await {
            Ok(rows) => {
                let mut o = self.peer_outcomes.lock().unwrap();
                for r in rows {
                    o.insert(
                        r.peer,
                        PeerOutcome {
                            last_success: r.last_success_at,
                            last_attempt: Some(r.finished_at),
                            outcome: r.status,
                            message: r.error,
                        },
                    );
                }
                self.outcomes_loaded.store(true, Ordering::Relaxed);
            }
            Err(e) => {
                warn!(error = %e, "push: loading peer sync history failed; will retry next cycle");
            }
        }
    }

    /// Decide which targets this cycle replicates to.
    /// - manual requests: always, over whatever route is active (error
    ///   if the peer is unreachable);
    /// - auto peers: when connected over an auto-eligible route AND the
    ///   cadence has elapsed since the last success. A peer without an
    ///   auto-eligible active route is skipped silently: route
    ///   reachability IS the locality policy. Once the last success is
    ///   more than 3x the cadence old that becomes a visible error, and
    ///   so does a target that has never synced.
    ///
    /// A queued "send now" outranks pause, but only for the peer it
    /// names: the auto schedule stays suspended.
    fn select_targets(
        &self,
        errors: &mut Vec<CycleError>,
    ) -> Vec<(String, Arc<PeerLink>, &'static str)> {
        let manual: BTreeSet<String> = std::mem::take(&mut *self.manual_requests.lock().unwrap());
        let mut selected = Vec::new();
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let paused = self.paused.load(Ordering::Relaxed);
        let history_loaded = self.outcomes_loaded.load(Ordering::Relaxed);
        for name in &self.config.targets {
            let link = self.link_for(name);
            if manual.contains(name) {
                match link {
                    Some((l, route, _)) => {
                        tracing::info!(peer = %name, route = %route, "manual push queued");
                        selected.push((name.clone(), l, "manual"));
                    }
                    None => errors.push(CycleError::PeerNotConnected { peer: name.clone() }),
                }
                continue;
            }
            if paused || self.peer_mode(name) != PeerMode::Auto {
                continue;
            }
            let (due_at, last_success) = {
                let outcomes = self.peer_outcomes.lock().unwrap();
                let outcome = outcomes.get(name);
                (
                    self.auto_due_at(name, outcome),
                    outcome.and_then(|o| o.last_success),
                )
            };
            let cadence = self.cadence_secs(name);
            let reason = match link {
                Some((l, _route, true)) => {
                    if due_at <= now {
                        selected.push((name.clone(), l, "auto"));
                    }
                    continue;
                }
                Some((_, _, false)) => BlockedReason::ManualRoute,
                None => BlockedReason::NotConnected,
            };
            // Until the history has loaded, a missing success means
            // "unknown", not "never synced".
            if last_success.is_none() && !history_loaded {
                continue;
            }
            errors.extend(blocked_target_error(
                name,
                reason,
                last_success,
                cadence,
                now,
            ));
        }
        selected
    }

    async fn run_cycle(
        &self,
        ctx: &JobContext,
        cancel: &CancellationToken,
        selected: Vec<(String, Arc<PeerLink>, &'static str)>,
        mut errors: Vec<CycleError>,
    ) -> (u64, CycleOutcome) {
        let mut total_bytes: u64 = 0;
        for (peer_name, link, reason) in selected {
            if cancel.is_cancelled() {
                break;
            }
            tracing::info!(peer = %peer_name, reason, "push: replicating to target");
            let mut peer_errors: Vec<CycleError> = Vec::new();
            let bytes = self
                .run_for_peer(ctx, cancel, &peer_name, &link, &mut peer_errors)
                .await;
            total_bytes += bytes;
            let finished = OffsetDateTime::now_utc().unix_timestamp();
            let (status, message) =
                classify_peer_attempt(cancel.is_cancelled(), self.config.dry_run, &peer_errors);
            let status = self.cut_short_as(status);
            if let Some(pool) = ctx.state.as_ref() {
                let _ = crate::state::push_syncs::record(
                    pool,
                    &self.config.name,
                    &peer_name,
                    finished,
                    status,
                    message.as_deref(),
                )
                .await;
            }
            {
                let mut o = self.peer_outcomes.lock().unwrap();
                let entry = o.entry(peer_name.clone()).or_default();
                entry.last_attempt = Some(finished);
                entry.outcome = Some(status);
                entry.message = message;
                if status == RunStatus::Ok {
                    entry.last_success = Some(finished);
                }
            }
            errors.extend(peer_errors);
        }
        let outcome = if errors.iter().any(CycleError::is_cancelled) {
            CycleOutcome::Cancelled
        } else if errors.is_empty() {
            CycleOutcome::Ok
        } else {
            CycleOutcome::Failed(errors)
        };
        (total_bytes, outcome)
    }

    /// Replicate every configured filesystem to one peer. Returns bytes
    /// streamed; errors accumulate into `errors`.
    async fn run_for_peer(
        &self,
        ctx: &JobContext,
        cancel: &CancellationToken,
        peer_name: &str,
        peer: &Arc<PeerLink>,
        errors: &mut Vec<CycleError>,
    ) -> u64 {
        let runner = ctx.zfs.command_runner();
        let sender_paths = match self.expand_filesystems(runner).await {
            Ok(p) => p,
            Err(e) => {
                errors.push(CycleError::ListDatasets(e));
                return 0;
            }
        };
        // Up to `parallel` filesystems replicate concurrently, each on
        // its own recv channel, one depth level at a time: a receive
        // creates its target's missing parent as a placeholder, and a
        // full stream cannot land on an existing dataset, so ancestors
        // finish before any descendant starts. The futures run on this
        // task (no spawn), so borrowing &self is fine.
        let errs = tokio::sync::Mutex::new(Vec::new());
        // Ancestors whose first full send failed this cycle: their
        // descendants are skipped, or they would leave that placeholder.
        let blocked = tokio::sync::Mutex::new(Vec::<String>::new());
        let without_snapshots = tokio::sync::Mutex::new(Vec::<String>::new());
        let cycle_bytes = std::sync::atomic::AtomicU64::new(0);
        self.queued_filesystems
            .store(sender_paths.len(), Ordering::Relaxed);
        for level in depth_levels(&sender_paths) {
            futures_util::StreamExt::for_each_concurrent(
                futures_util::stream::iter(level),
                self.parallel,
                |sender_path| {
                    let errs = &errs;
                    let blocked = &blocked;
                    let without_snapshots = &without_snapshots;
                    let cycle_bytes = &cycle_bytes;
                    async move {
                        // Claimed here rather than on completion: what makes
                        // cancelling worthwhile is work not yet STARTED.
                        self.queued_filesystems.fetch_sub(1, Ordering::Relaxed);
                        if cancel.is_cancelled() {
                            return;
                        }
                        let ancestor = blocked
                            .lock()
                            .await
                            .iter()
                            .find(|a| is_ancestor(a, sender_path))
                            .cloned();
                        if let Some(ancestor) = ancestor {
                            let e = CycleError::AncestorFailed {
                                dataset: sender_path.to_string(),
                                ancestor,
                            };
                            warn!(error = %e);
                            errs.lock().await.push(e);
                            return;
                        }
                        let (bytes, outcome) = self
                            .replicate_one(ctx, cancel, peer_name, peer, sender_path)
                            .await;
                        cycle_bytes.fetch_add(bytes, Ordering::Relaxed);
                        match outcome {
                            StepOutcome::Failed {
                                error,
                                target_absent,
                            } => {
                                if target_absent {
                                    blocked.lock().await.push(sender_path.to_string());
                                }
                                errs.lock().await.push(error);
                            }
                            StepOutcome::NoSnapshots => {
                                without_snapshots.lock().await.push(sender_path.to_string());
                            }
                            StepOutcome::Done | StepOutcome::Advanced => {}
                        }
                    }
                },
            )
            .await;
        }
        self.queued_filesystems.store(0, Ordering::Relaxed);
        errors.extend(errs.into_inner());
        let without_snapshots = without_snapshots.into_inner();
        let cancelled = cancel.is_cancelled();
        match nothing_to_replicate(
            sender_paths.len(),
            without_snapshots.len(),
            cancelled,
            errors,
            &self
                .config
                .snapshot_filter()
                .as_regex_str()
                .unwrap_or_default(),
        ) {
            Some(error) => {
                warn!(error = %error);
                errors.push(error);
            }
            // A cut-short attempt did not look at every filesystem.
            None if !cancelled => self
                .unsnapshotted
                .report(&self.config.name, without_snapshots),
            None => {}
        }
        cycle_bytes.into_inner()
    }

    /// Replicate one filesystem to one peer until the receiver holds the
    /// sender's head or a step fails. Returns bytes actually sent and how
    /// the last step ended; `Advanced` means it stopped early.
    ///
    /// A step moves the receiver by one plan: a resume finishes only the
    /// snapshot the token names, a full send lands one snapshot, and in
    /// `all` mode a `-I` stream stops at the head that existed when it
    /// was planned. The loop re-plans after every successful step so the
    /// receiver does not sit at an old snapshot until the next scheduled
    /// cycle. Bounded so a snap job racing ahead of the push cannot keep
    /// the cycle alive forever.
    async fn replicate_one(
        &self,
        ctx: &JobContext,
        cancel: &CancellationToken,
        peer_name: &str,
        peer: &Arc<PeerLink>,
        sender_path: &str,
    ) -> (u64, StepOutcome) {
        const MAX_STEPS_PER_CYCLE: usize = 16;
        let mut total = 0u64;
        for step in 1.. {
            let (bytes, outcome) = self
                .replicate_step(ctx, cancel, peer_name, peer, sender_path)
                .await;
            total += bytes;
            if !matches!(outcome, StepOutcome::Advanced)
                || self.config.dry_run
                || cancel.is_cancelled()
            {
                return (total, outcome);
            }
            if step >= MAX_STEPS_PER_CYCLE {
                warn!(
                    sender = %sender_path,
                    steps = step,
                    "push: still behind the sender's head after the per-cycle step limit; continuing next cycle"
                );
                return (total, outcome);
            }
        }
        unreachable!("the step loop returns from inside");
    }

    /// Plan + execute one step for one filesystem against one peer.
    async fn replicate_step(
        &self,
        ctx: &JobContext,
        cancel: &CancellationToken,
        peer_name: &str,
        peer: &Arc<PeerLink>,
        sender_path: &str,
    ) -> (u64, StepOutcome) {
        let runner = ctx.zfs.command_runner();
        // Literal concat: target = root_fs/sender_path.
        let target = format!("{}/{}", self.config.target.root_fs, sender_path);
        tracing::info!(sender = %sender_path, target = %target, "push: planning");
        let (plan, sender_snaps) = match plan_one_filesystem(
            runner,
            peer.as_ref(),
            sender_path,
            &target,
            &self.filter,
            self.config.replicate,
        )
        .await
        {
            Ok(p) => p,
            Err(source) => {
                let error = CycleError::Plan {
                    dataset: sender_path.to_string(),
                    source,
                };
                warn!(error = %error);
                return (
                    0,
                    StepOutcome::Failed {
                        error,
                        target_absent: false,
                    },
                );
            }
        };
        let target_absent = matches!(plan, SnapshotPlan::Full { .. });
        let failed = |error: CycleError| StepOutcome::Failed {
            error,
            target_absent,
        };
        // If the planner picked discard, send the explicit RPC before
        // opening the recv channel — it's idempotent and makes the recv
        // channel's first action a fresh, clean recv.
        let needs_discard = matches!(
            plan,
            SnapshotPlan::Full {
                discard_partial_recv: true,
                ..
            } | SnapshotPlan::Incremental {
                discard_partial_recv: true,
                ..
            } | SnapshotPlan::IncrementalAll {
                discard_partial_recv: true,
                ..
            } | SnapshotPlan::IncrementalFromBookmark {
                discard_partial_recv: true,
                ..
            }
        );
        if needs_discard {
            if self.config.dry_run {
                tracing::info!(target = %target, "push: dry-run would discard partial receive state");
            } else if let Err(source) = peer.discard_partial_recv(target.clone()).await {
                let error = CycleError::DiscardPartial {
                    target: target.clone(),
                    source,
                };
                warn!(error = %error, "refusing to open recv stream");
                return (0, failed(error));
            }
        }
        let kind = match &plan {
            SnapshotPlan::Nothing if sender_snaps.is_empty() => {
                tracing::info!(sender = %sender_path, "push: no snapshot matches the job's filter");
                return (0, StepOutcome::NoSnapshots);
            }
            SnapshotPlan::Nothing => {
                tracing::info!(sender = %sender_path, "push: nothing to do");
                return (0, StepOutcome::Done);
            }
            SnapshotPlan::Full { to, .. } => {
                tracing::info!(sender = %sender_path, to = %to.name, "push: full send");
                TransferKind::Full
            }
            SnapshotPlan::Incremental { from, to, .. } => {
                tracing::info!(
                    sender = %sender_path, from = %from.name, to = %to.name,
                    "push: incremental send"
                );
                TransferKind::Incremental
            }
            SnapshotPlan::IncrementalAll { from, to, .. } => {
                tracing::info!(
                    sender = %sender_path, from = %from.name, to = %to.name,
                    "push: incremental send with every snapshot in between"
                );
                TransferKind::Incremental
            }
            SnapshotPlan::IncrementalFromBookmark { from, to, .. } => {
                tracing::info!(
                    sender = %sender_path, from_bookmark = %from.name, to = %to.name,
                    "push: incremental send from bookmark"
                );
                TransferKind::Incremental
            }
            SnapshotPlan::Resume { decoded, .. } => {
                tracing::info!(
                    sender = %sender_path,
                    to = %decoded.to_name,
                    bytes = decoded.bytes_received,
                    "push: resuming from token"
                );
                TransferKind::Resume
            }
        };
        if self.config.dry_run {
            tracing::info!(sender = %sender_path, target = %target, "push: dry-run skipping execution");
            return (0, StepOutcome::Advanced);
        }
        // Total is a dry-run estimate; resume streams have no cheap one.
        let total = match build_send_args(&plan, sender_path, &self.config.send) {
            Some(args) if kind != TransferKind::Resume => zfskit::send::dry_run(runner, &args)
                .await
                .ok()
                .map(|d| d.total_bytes),
            _ => None,
        };
        let key = format!("{peer_name}:{sender_path}");
        let now = OffsetDateTime::now_utc().unix_timestamp();
        self.transfers.lock().unwrap().insert(
            key.clone(),
            TransferInfo {
                dataset: sender_path.to_string(),
                peer: peer_name.to_string(),
                kind,
                bytes_sent: 0,
                total_bytes: total,
                started_at: now,
                phase: TransferPhase::Sending,
                phase_since: now,
            },
        );
        let step = StepCtx {
            runner,
            peer: peer.as_ref(),
            job_name: &self.config.name,
            peer_name,
            flags: &self.config.send,
            limiter: self.limiter.as_deref(),
            cancel,
            transfers: &self.transfers,
        };
        let res = run_one_filesystem(&step, sender_path, &target, &plan, &sender_snaps, &key).await;
        let bytes = self
            .transfers
            .lock()
            .unwrap()
            .remove(&key)
            .map(|t| t.bytes_sent)
            .unwrap_or(0);
        match res {
            Ok(()) => (bytes, StepOutcome::Advanced),
            Err(StepError::Cancelled) => {
                tracing::info!(sender = %sender_path, "push: transfer cancelled");
                (bytes, failed(CycleError::Cancelled))
            }
            Err(source) => {
                let error = CycleError::Step {
                    dataset: sender_path.to_string(),
                    source,
                };
                warn!(error = %error);
                (bytes, failed(error))
            }
        }
    }

    /// Whether aborting the cycle would still cut short real work. Once
    /// every slot has handed off to `zfs recv` there is nothing left to
    /// interrupt, so cancel/pause degrade to no-ops. Filesystems the
    /// cycle has not started yet count: stopping now spares them.
    fn cancellable_now(&self) -> bool {
        if self.queued_filesystems.load(Ordering::Relaxed) > 0 {
            return true;
        }
        let transfers = self.transfers.lock().unwrap();
        transfers.is_empty()
            || transfers.values().any(|t| {
                !matches!(
                    t.phase,
                    TransferPhase::Finalizing
                        | TransferPhase::Committing
                        | TransferPhase::Cancelling
                )
            })
    }

    /// How long to sleep before the next scheduling decision. Earliest
    /// auto-target due time wins; a due-but-blocked target degrades to
    /// a fixed retry so the loop doesn't spin; no auto targets = the
    /// fallback (manual requests wake us via Notify anyway).
    fn next_wake(&self, fallback: StdDuration) -> StdDuration {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let outcomes = self.peer_outcomes.lock().unwrap();
        let mut earliest: Option<i64> = None;
        for name in &self.config.targets {
            if self.peer_mode(name) != PeerMode::Auto {
                continue;
            }
            let due_at = self.auto_due_at(name, outcomes.get(name));
            earliest = Some(earliest.map_or(due_at, |e| e.min(due_at)));
        }
        let nap = match earliest {
            None => fallback,
            Some(at) if at <= now => BLOCKED_RETRY,
            Some(at) => StdDuration::from_secs((at - now) as u64).min(fallback),
        };
        nap.max(StdDuration::from_secs(10))
    }

    async fn run_and_record(
        &self,
        ctx: &JobContext,
        cancel: &CancellationToken,
        interval: StdDuration,
    ) {
        // While paused, scheduled ticks are no-ops, but queued manual
        // requests still run.
        if self.paused.load(Ordering::Relaxed) && self.manual_requests.lock().unwrap().is_empty() {
            return;
        }
        let job_name = &self.config.name;
        self.ensure_outcomes_loaded(ctx).await;
        let mut errors: Vec<CycleError> = Vec::new();
        let selected = self.select_targets(&mut errors);
        // A tick where nothing is due records no job_runs row: a 15m
        // cycle against a 1d auto_interval would otherwise write 96
        // no-op rows a day into the history.
        let newly_blocked = self.reported_blocked.remember(&errors);
        if is_idle_wake(selected.is_empty(), newly_blocked, &errors) {
            self.record_idle_tick(interval);
            return;
        }
        self.mark_running();
        // Child token: cancel/pause abort just this cycle, daemon
        // shutdown (the parent) still cancels everything.
        let cycle_token = cancel.child_token();
        {
            let mut slot = self.cycle_cancel.lock().unwrap();
            self.stop_requested.store(false, Ordering::Relaxed);
            *slot = Some(cycle_token.clone());
        }
        let started_at = OffsetDateTime::now_utc().unix_timestamp();
        let run_id = match ctx.state.as_ref() {
            Some(pool) => crate::state::job_runs::record_start(pool, job_name, started_at)
                .await
                .ok(),
            None => None,
        };
        let (bytes, outcome) = self.run_cycle(ctx, &cycle_token, selected, errors).await;
        *self.cycle_cancel.lock().unwrap() = None;
        let finished_at = OffsetDateTime::now_utc().unix_timestamp();
        let (status, message) = match &outcome {
            CycleOutcome::Ok if self.config.dry_run => (RunStatus::DryRun, None),
            CycleOutcome::Ok => (RunStatus::Ok, None),
            CycleOutcome::Cancelled => (self.cut_short_as(RunStatus::Cancelled), None),
            CycleOutcome::Failed(errors) => (RunStatus::Error, Some(join_errors(errors))),
        };
        if let (Some(pool), Some(run_id)) = (ctx.state.as_ref(), run_id) {
            let _ = crate::state::job_runs::record_finish(
                pool,
                run_id,
                finished_at,
                status,
                message.as_deref(),
                Some(bytes as i64),
            )
            .await;
        }
        self.record_cycle(message, interval);
    }
}

impl Job for PushJob {
    fn name(&self) -> &str {
        &self.config.name
    }

    fn status(&self) -> JobStatus {
        let base = self.status.lock().unwrap().render(&self.config.name);
        let transfers = {
            let g = self.transfers.lock().unwrap();
            let mut v: Vec<TransferInfo> = g.values().cloned().collect();
            v.sort_by(|a, b| (a.started_at, &a.dataset).cmp(&(b.started_at, &b.dataset)));
            v
        };
        let cancellable = self.cycle_cancel.lock().unwrap().is_some() && self.cancellable_now();
        let queued: BTreeSet<String> = self.manual_requests.lock().unwrap().clone();
        let outcomes = self.peer_outcomes.lock().unwrap();
        let targets = self
            .config
            .targets
            .iter()
            .map(|name| {
                let outcome = outcomes.get(name).cloned().unwrap_or_default();
                let entry = self.peers.as_ref().and_then(|p| p.get(name));
                let route = entry.as_ref().and_then(|e| e.active_route().cloned());
                let mode = self.peer_mode(name);
                TargetStatus {
                    peer: name.clone(),
                    mode: match mode {
                        PeerMode::Auto => arctern_api::PeerMode::Auto,
                        PeerMode::Manual => arctern_api::PeerMode::Manual,
                    },
                    connected: entry.as_ref().is_some_and(|e| e.link.is_some()),
                    route: route.as_ref().map(|r| r.name.clone()),
                    route_auto: route.as_ref().is_some_and(|r| r.auto),
                    manual_queued: queued.contains(name),
                    auto_interval_secs: self.peer_auto_interval(name).map(|d| d.as_secs()),
                    next_auto_at: (mode == PeerMode::Auto)
                        .then(|| self.auto_due_at(name, outcomes.get(name))),
                    last_success: outcome.last_success,
                    last_attempt: outcome.last_attempt,
                    last_outcome: outcome.outcome,
                    last_message: outcome.message.clone(),
                    last_error: (outcome.outcome == Some(RunStatus::Error))
                        .then_some(outcome.message)
                        .flatten(),
                }
            })
            .collect();
        JobStatus::Push(PushJobStatus {
            name: base.name,
            last_run: base.last_run,
            next_run: base.next_run,
            last_error: base.last_error,
            running: base.running,
            paused: self.paused.load(Ordering::Relaxed),
            cancellable,
            dry_run: self.config.dry_run,
            transfers,
            targets,
        })
    }

    fn wakeup(&self) {
        self.wakeup.notify_one();
    }

    fn cancel_current(&self) -> ControlOutcome {
        // Held across the flag and the cancel so a cycle that starts in
        // between cannot inherit this Stop.
        let slot = self.cycle_cancel.lock().unwrap();
        match slot.as_ref() {
            Some(token) if self.cancellable_now() => {
                self.stop_requested.store(true, Ordering::Relaxed);
                token.cancel();
                ControlOutcome::Applied
            }
            _ => ControlOutcome::Unsupported,
        }
    }

    fn pause(&self) -> ControlOutcome {
        self.paused.store(true, Ordering::Relaxed);
        if self.cancellable_now()
            && let Some(tok) = self.cycle_cancel.lock().unwrap().as_ref()
        {
            tok.cancel();
        }
        ControlOutcome::Applied
    }

    fn resume(&self) -> ControlOutcome {
        self.paused.store(false, Ordering::Relaxed);
        self.wakeup.notify_one();
        ControlOutcome::Applied
    }

    fn request_push(&self, peer: &str) -> Result<(), PushRequestError> {
        if !self.config.targets.iter().any(|t| t == peer) {
            return Err(PushRequestError::NotATarget {
                job: self.config.name.clone(),
                peer: peer.to_string(),
            });
        }
        self.manual_requests
            .lock()
            .unwrap()
            .insert(peer.to_string());
        self.wakeup.notify_one();
        Ok(())
    }

    fn run(
        self: Arc<Self>,
        ctx: JobContext,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let span = info_span!("push_job", name = %self.config.name);
        Box::pin(
            async move {
                let interval = self.config.interval.unwrap_or(FALLBACK_POLL);
                // A push cycle needs a connected peer: give the eager
                // reconnect tasks a short grace so a daemon restart does
                // not immediately record a "peer not connected" run. If
                // nothing connects within the grace, run anyway: a manual
                // request, or an auto target that has never synced or is
                // stale, then records why it could not replicate.
                const CONNECT_GRACE: StdDuration = StdDuration::from_secs(30);
                let deadline = tokio::time::Instant::now() + CONNECT_GRACE;
                while !self.any_link() && tokio::time::Instant::now() < deadline {
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = sleep(StdDuration::from_secs(1)) => {}
                    }
                }
                self.run_and_record(&ctx, &cancel, interval).await;
                // Event-driven: sleep until the earliest auto target is
                // due; wake early on a manual request or a peer
                // connectivity change. `interval` only bounds the blind
                // sleep.
                let mut peers_rx = self.peers.as_ref().map(PeersState::subscribe);
                loop {
                    let nap = self.next_wake(interval);
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = sleep(nap) => {}
                        _ = self.wakeup.notified() => {}
                        _ = async {
                            match peers_rx.as_mut() {
                                Some(rx) => { let _ = rx.changed().await; }
                                None => std::future::pending::<()>().await,
                            }
                        } => {}
                    }
                    self.run_and_record(&ctx, &cancel, interval).await;
                }
            }
            .instrument(span),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(targets: &[&str]) -> PushJobConfig {
        let list = targets
            .iter()
            .map(|t| format!("{t:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        toml::from_str(&format!(
            r#"
name = "push_test"
targets = [{list}]
filesystems = {{ "novafs/data<" = true }}
target = {{ root_fs = "backup/nova" }}
"#
        ))
        .expect("test config parses")
    }

    fn test_job(targets: &[&str]) -> PushJob {
        PushJob::new(test_config(targets), None, &[]).expect("job builds")
    }

    fn test_job_with_interval(interval: &str) -> PushJob {
        let cfg: PushJobConfig = toml::from_str(&format!(
            r#"
name = "push_test"
targets = ["mira"]
interval = "{interval}"
filesystems = {{ "novafs/data<" = true }}
target = {{ root_fs = "backup/nova" }}
"#
        ))
        .expect("test config parses");
        PushJob::new(cfg, None, &[]).expect("job builds")
    }

    fn record_success(job: &PushJob, peer: &str, at: i64) {
        let mut o = job.peer_outcomes.lock().unwrap();
        let e = o.entry(peer.to_string()).or_default();
        e.last_success = Some(at);
        e.last_attempt = Some(at);
        e.outcome = Some(RunStatus::Ok);
    }

    fn push_status(job: &PushJob) -> PushJobStatus {
        match job.status() {
            JobStatus::Push(s) => s,
            other => panic!("push job reported {other:?}"),
        }
    }

    // A peer with no `auto_interval` was due on every wake, so it
    // replicated on the loop's retry floor and the job's own `interval`
    // never applied.
    #[tokio::test]
    async fn a_peer_without_its_own_interval_follows_the_jobs_interval() {
        let job = test_job_with_interval("1h");
        let now = OffsetDateTime::now_utc().unix_timestamp();
        record_success(&job, "mira", now - 60);

        let nap = job.next_wake(StdDuration::from_secs(24 * 3600));
        assert!(
            nap > BLOCKED_RETRY,
            "slept {nap:?}, which is the retry floor rather than the configured interval"
        );
        assert!(
            nap <= StdDuration::from_secs(3600),
            "slept too long: {nap:?}"
        );
    }

    #[tokio::test]
    async fn a_peer_that_has_never_synced_is_due_at_once() {
        let job = test_job_with_interval("1h");
        assert_eq!(
            job.next_wake(StdDuration::from_secs(24 * 3600)),
            BLOCKED_RETRY
        );
    }

    // No PeerLink can be built without a real SSH session, so the auto
    // branch is observed through its other side effect: an auto target
    // whose last success is far past its cadence reports staleness.
    #[tokio::test]
    async fn a_manual_push_does_not_resume_a_paused_jobs_schedule() {
        let long_ago = OffsetDateTime::now_utc().unix_timestamp() - 10 * 86_400;

        let running = test_job(&["mira", "elsewhere"]);
        record_success(&running, "elsewhere", long_ago);
        let mut errors = Vec::new();
        running.select_targets(&mut errors);
        assert!(
            errors.iter().any(
                |e| matches!(e, CycleError::AutoTargetStale { peer, .. } if peer == "elsewhere")
            ),
            "a running job must still consider its auto targets: {errors:?}"
        );

        let paused = test_job(&["mira", "elsewhere"]);
        record_success(&paused, "elsewhere", long_ago);
        paused.pause();
        paused.request_push("mira").expect("mira is a target");
        let mut errors = Vec::new();
        let selected = paused.select_targets(&mut errors);

        let names: Vec<&str> = selected.iter().map(|(n, _, _)| n.as_str()).collect();
        assert!(
            names.is_empty(),
            "paused job selected {names:?} for a scheduled sync"
        );
        assert!(
            !errors
                .iter()
                .any(|e| matches!(e, CycleError::AutoTargetStale { .. })),
            "paused job still evaluated its auto schedule: {errors:?}"
        );
    }

    fn record_cut_short(job: &PushJob, peer: &str, status: RunStatus, success: i64, cut: i64) {
        let mut o = job.peer_outcomes.lock().unwrap();
        let e = o.entry(peer.to_string()).or_default();
        e.last_success = Some(success);
        e.last_attempt = Some(cut);
        e.outcome = Some(status);
    }

    // A daily push cut short a minute ago, last success two days back.
    // Stopped by the operator it waits out the interval; interrupted by a
    // pause or a daemon restart it is due immediately, so the retry
    // floor is what bounds the sleep.
    #[tokio::test]
    async fn only_an_operator_stop_postpones_the_next_auto_sync() {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let day = StdDuration::from_secs(24 * 3600);

        let stopped = test_job_with_interval("1d");
        record_cut_short(
            &stopped,
            "mira",
            RunStatus::Cancelled,
            now - 2 * 86_400,
            now - 60,
        );
        assert!(
            stopped.next_wake(day) > StdDuration::from_secs(23 * 3600),
            "a stopped transfer was rescheduled early"
        );

        let interrupted = test_job_with_interval("1d");
        record_cut_short(
            &interrupted,
            "mira",
            RunStatus::Interrupted,
            now - 2 * 86_400,
            now - 60,
        );
        assert_eq!(
            interrupted.next_wake(day),
            BLOCKED_RETRY,
            "an interrupted transfer must be due at once"
        );
    }

    fn next_auto_at(job: &PushJob) -> Option<i64> {
        push_status(job).targets[0].next_auto_at
    }

    // The UI recomputed the due time as last_success + auto_interval and
    // called a peer without its own auto_interval "due now" every time.
    #[test]
    fn status_reports_when_the_scheduler_will_sync_next() {
        let now = OffsetDateTime::now_utc().unix_timestamp();

        let job = test_job_with_interval("1h");
        assert_eq!(next_auto_at(&job), Some(0), "never synced is due at once");
        record_success(&job, "mira", now - 300);
        assert_eq!(next_auto_at(&job), Some(now - 300 + 3600));

        let stopped = test_job_with_interval("1d");
        record_cut_short(
            &stopped,
            "mira",
            RunStatus::Cancelled,
            now - 2 * 86_400,
            now - 60,
        );
        assert_eq!(next_auto_at(&stopped), Some(now - 60 + 86_400));

        let interrupted = test_job_with_interval("1d");
        record_cut_short(
            &interrupted,
            "mira",
            RunStatus::Interrupted,
            now - 2 * 86_400,
            now - 60,
        );
        assert_eq!(next_auto_at(&interrupted), Some(now - 86_400));

        let manual = PeerConfig {
            name: "mira".into(),
            ssh_target: None,
            routes: Vec::new(),
            mode: PeerMode::Manual,
            auto_interval: None,
        };
        let job = PushJob::new(test_config(&["mira"]), None, &[manual]).expect("job builds");
        record_success(&job, "mira", now - 300);
        assert_eq!(next_auto_at(&job), None);
    }

    #[test]
    fn a_cut_short_cycle_is_cancelled_only_after_an_operator_stop() {
        let stopped = test_job(&["mira"]);
        *stopped.cycle_cancel.lock().unwrap() = Some(CancellationToken::new());
        assert_eq!(stopped.cancel_current(), ControlOutcome::Applied);
        assert_eq!(
            stopped.cut_short_as(RunStatus::Cancelled),
            RunStatus::Cancelled
        );

        // Pause fires the same token.
        let paused = test_job(&["mira"]);
        let token = CancellationToken::new();
        *paused.cycle_cancel.lock().unwrap() = Some(token.clone());
        paused.pause();
        assert!(token.is_cancelled());
        assert_eq!(
            paused.cut_short_as(RunStatus::Cancelled),
            RunStatus::Interrupted
        );

        // Daemon shutdown cancels the parent token and touches nothing
        // on the job.
        let shut_down = test_job(&["mira"]);
        assert_eq!(
            shut_down.cut_short_as(RunStatus::Cancelled),
            RunStatus::Interrupted
        );
        assert_eq!(shut_down.cut_short_as(RunStatus::Ok), RunStatus::Ok);
        assert_eq!(shut_down.cut_short_as(RunStatus::Error), RunStatus::Error);
    }

    fn transfer(peer: &str, phase: TransferPhase) -> TransferInfo {
        TransferInfo {
            dataset: "novafs/data".into(),
            peer: peer.into(),
            kind: TransferKind::Incremental,
            bytes_sent: 1,
            total_bytes: None,
            started_at: 0,
            phase,
            phase_since: 0,
        }
    }

    #[tokio::test]
    async fn manual_request_is_visible_in_status_until_the_cycle_drains_it() {
        let job = test_job(&["mira"]);
        assert!(!push_status(&job).targets[0].manual_queued);

        job.request_push("mira").expect("mira is a target");
        assert!(push_status(&job).targets[0].manual_queued);

        let mut errors = Vec::new();
        job.select_targets(&mut errors);
        assert!(
            !push_status(&job).targets[0].manual_queued,
            "select_targets drains the request set, so the flag must clear with it"
        );
    }

    #[test]
    fn manual_request_rejects_a_peer_that_is_not_a_target() {
        let job = test_job(&["mira"]);
        assert_eq!(
            job.request_push("nowhere"),
            Err(PushRequestError::NotATarget {
                job: "push_test".into(),
                peer: "nowhere".into()
            })
        );
        assert!(!push_status(&job).targets[0].manual_queued);
    }

    #[test]
    fn cancellable_is_false_without_a_running_cycle() {
        let job = test_job(&["mira"]);
        assert!(!push_status(&job).cancellable);
        assert_eq!(job.cancel_current(), ControlOutcome::Unsupported);
    }

    // With several filesystems in a cycle, the last running slot can sit
    // in finalizing while the rest of the queue has not started.
    // Cancelling then spares everything still queued.
    #[test]
    fn a_cycle_with_queued_filesystems_can_still_be_stopped() {
        let job = test_job(&["mira"]);
        *job.cycle_cancel.lock().unwrap() = Some(CancellationToken::new());
        job.transfers
            .lock()
            .unwrap()
            .insert("a".into(), transfer("mira", TransferPhase::Finalizing));

        assert!(!push_status(&job).cancellable);

        job.queued_filesystems.store(2, Ordering::Relaxed);
        assert!(
            push_status(&job).cancellable,
            "queued filesystems make cancelling worthwhile"
        );
        assert_eq!(job.cancel_current(), ControlOutcome::Applied);
    }

    #[test]
    fn cancellable_tracks_the_transfer_phases() {
        let job = test_job(&["mira"]);
        *job.cycle_cancel.lock().unwrap() = Some(CancellationToken::new());

        assert!(push_status(&job).cancellable);

        job.transfers
            .lock()
            .unwrap()
            .insert("a".into(), transfer("mira", TransferPhase::Sending));
        assert!(push_status(&job).cancellable);

        job.transfers
            .lock()
            .unwrap()
            .insert("a".into(), transfer("mira", TransferPhase::Finalizing));
        assert!(!push_status(&job).cancellable);
        assert_eq!(job.cancel_current(), ControlOutcome::Unsupported);

        job.transfers
            .lock()
            .unwrap()
            .insert("b".into(), transfer("mira", TransferPhase::WaitingReceiver));
        assert!(push_status(&job).cancellable);
        assert_eq!(job.cancel_current(), ControlOutcome::Applied);
    }

    // With `parallel >= 2` a child could start before its parent and create
    // the parent as a placeholder, after which the parent's full stream
    // was refused forever. Depth levels run in sequence, so that cannot
    // happen; order within a level is the listing order.
    #[test]
    fn filesystems_are_scheduled_parents_first() {
        let paths: Vec<String> = [
            "tank/a/b/c",
            "tank/a",
            "tank/z",
            "tank",
            "tank/a/b",
            "tank/z/y",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(
            depth_levels(&paths),
            vec![
                vec!["tank"],
                vec!["tank/a", "tank/z"],
                vec!["tank/a/b", "tank/z/y"],
                vec!["tank/a/b/c"],
            ]
        );
        assert!(depth_levels(&[]).is_empty());
    }

    #[test]
    fn ancestry_is_by_path_component() {
        assert!(is_ancestor("tank/a", "tank/a/b"));
        assert!(is_ancestor("tank", "tank/a/b/c"));
        assert!(!is_ancestor("tank/a", "tank/ab"));
        assert!(!is_ancestor("tank/a", "tank/a"));
        assert!(!is_ancestor("tank/a/b", "tank/a"));
    }

    #[test]
    fn cancellation_is_not_a_peer_error() {
        assert_eq!(
            classify_peer_attempt(true, false, &[CycleError::Cancelled]),
            (RunStatus::Cancelled, None)
        );
    }

    // The token can clear between the step reporting and the classifier
    // reading it, so the variant has to carry the verdict on its own.
    #[test]
    fn a_cancelled_step_outranks_a_token_that_already_cleared() {
        assert_eq!(
            classify_peer_attempt(
                false,
                false,
                &[CycleError::Step {
                    dataset: "tank/a".into(),
                    source: StepError::Cancelled
                }]
            ),
            (RunStatus::Cancelled, None)
        );
    }

    // `ok` becomes `last_success_at`, which schedules the next auto sync
    // and paints the target "synced". A plan-only cycle sent nothing and
    // must not earn either.
    #[test]
    fn a_clean_dry_run_is_not_a_sync() {
        assert_eq!(
            classify_peer_attempt(false, true, &[]),
            (RunStatus::DryRun, None)
        );
        assert_eq!(
            classify_peer_attempt(false, true, &[CycleError::Cancelled]),
            (RunStatus::Cancelled, None)
        );
        assert_eq!(
            classify_peer_attempt(
                false,
                true,
                &[CycleError::PeerNotConnected {
                    peer: "mira".into()
                }]
            )
            .0,
            RunStatus::Error
        );
    }

    #[test]
    fn a_dry_run_job_says_so_in_its_status() {
        let cfg: PushJobConfig = toml::from_str(
            r#"
name = "push_test"
targets = ["mira"]
dry_run = true
filesystems = { "novafs/data" = true }
target = { root_fs = "backup/nova" }
"#,
        )
        .expect("test config parses");
        let job = PushJob::new(cfg, None, &[]).expect("job builds");
        assert!(push_status(&job).dry_run);
        assert!(!push_status(&test_job(&["mira"])).dry_run);
    }

    // A receiver's own wording that happens to contain "cancelled" must
    // stay an error: the verdict lives in the variant, not the text.
    #[test]
    fn a_failure_mentioning_cancellation_is_still_a_failure() {
        let (status, message) = classify_peer_attempt(
            false,
            false,
            &[CycleError::Step {
                dataset: "tank/a".into(),
                source: StepError::Receiver {
                    code: arctern_transport::ErrorCode::Zfs,
                    message: "cancelled".into(),
                },
            }],
        );
        assert_eq!(status, RunStatus::Error);
        assert_eq!(
            message.as_deref(),
            Some("execute tank/a: receiver: cancelled")
        );
    }

    #[test]
    fn several_failures_are_reported_together() {
        let (status, message) = classify_peer_attempt(
            false,
            false,
            &[
                CycleError::PeerNotConnected {
                    peer: "mira".into(),
                },
                CycleError::AncestorFailed {
                    dataset: "tank/a/b".into(),
                    ancestor: "tank/a".into(),
                },
            ],
        );
        assert_eq!(status, RunStatus::Error);
        assert_eq!(
            message.as_deref(),
            Some(
                "manual push to \"mira\": peer not connected; tank/a/b: skipped, the first full \
                 send of tank/a failed this cycle"
            )
        );
    }

    #[test]
    fn a_clean_peer_attempt_is_ok() {
        assert_eq!(
            classify_peer_attempt(false, false, &[]),
            (RunStatus::Ok, None)
        );
    }

    fn wake(job: &PushJob) -> (Vec<CycleError>, bool) {
        let mut errors = Vec::new();
        let selected = job.select_targets(&mut errors);
        let newly_blocked = job.reported_blocked.remember(&errors);
        let idle = is_idle_wake(selected.is_empty(), newly_blocked, &errors);
        (errors, idle)
    }

    fn mark_history_loaded(job: &PushJob) {
        job.outcomes_loaded.store(true, Ordering::Relaxed);
    }

    // Every failed reconnect attempt wakes the job, and each wake wrote
    // another failed run for the same stale target: about one a minute
    // for a laptop away from its receiver.
    #[test]
    fn a_stale_target_is_recorded_once_per_episode() {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let long_ago = now - 10 * 86_400;
        let job = test_job(&["mira", "elsewhere"]);
        record_success(&job, "mira", long_ago);
        record_success(&job, "elsewhere", now);

        let (errors, idle) = wake(&job);
        assert!(!idle, "the first stale wake must be recorded: {errors:?}");
        let (errors, idle) = wake(&job);
        assert!(
            idle,
            "an already reported stale target recorded again: {errors:?}"
        );

        record_success(&job, "elsewhere", long_ago);
        let (errors, idle) = wake(&job);
        assert!(!idle, "a newly stale target was not recorded: {errors:?}");
        assert!(wake(&job).1);

        record_success(&job, "mira", now);
        assert!(wake(&job).1);
        record_success(&job, "mira", long_ago);
        let (errors, idle) = wake(&job);
        assert!(
            !idle,
            "a target stale again after recovering was not recorded: {errors:?}"
        );
    }

    // A wake that also carries a failed manual request is a real cycle,
    // whatever was reported before.
    #[test]
    fn a_reported_stale_target_does_not_hide_a_manual_failure() {
        let job = test_job(&["mira"]);
        record_success(&job, "mira", 0);
        assert!(!wake(&job).1);

        job.request_push("mira").expect("mira is a target");
        let (errors, idle) = wake(&job);
        assert!(!idle, "the manual failure was dropped: {errors:?}");
    }

    // After an operator Stop the schedule anchor is the Stop time, so a
    // target whose last success was ten days old looked fresh and its
    // staleness went unreported.
    #[test]
    fn staleness_is_measured_from_the_last_success() {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let job = test_job_with_interval("1h");
        record_cut_short(
            &job,
            "mira",
            RunStatus::Cancelled,
            now - 10 * 86_400,
            now - 60,
        );

        let mut errors = Vec::new();
        job.select_targets(&mut errors);
        assert!(
            matches!(
                errors.as_slice(),
                [CycleError::AutoTargetStale { hours: 240, .. }]
            ),
            "{errors:?}"
        );
    }

    // A new job with a wrong `ssh_target` never connected and never
    // showed an error, because staleness needs a prior success.
    #[test]
    fn a_never_synced_unreachable_auto_target_is_an_error() {
        let job = test_job(&["mira"]);
        mark_history_loaded(&job);
        let mut errors = Vec::new();
        job.select_targets(&mut errors);
        assert!(
            matches!(
                errors.as_slice(),
                [CycleError::AutoTargetNeverSynced {
                    reason: BlockedReason::NotConnected,
                    ..
                }]
            ),
            "{errors:?}"
        );
        assert_eq!(
            errors[0].to_string(),
            "auto target \"mira\" has never synced: peer not connected"
        );
        assert_eq!(
            blocked_target_error("mira", BlockedReason::ManualRoute, None, 3600, 0)
                .map(|e| e.to_string())
                .as_deref(),
            Some("auto target \"mira\" has never synced: the active route is manual-only")
        );

        let manual = PeerConfig {
            name: "mira".into(),
            ssh_target: None,
            routes: Vec::new(),
            mode: PeerMode::Manual,
            auto_interval: None,
        };
        let job = PushJob::new(test_config(&["mira"]), None, &[manual]).expect("job builds");
        mark_history_loaded(&job);
        let mut errors = Vec::new();
        job.select_targets(&mut errors);
        assert!(
            errors.is_empty(),
            "a manual-mode peer must stay silent: {errors:?}"
        );
    }

    // A failed history load leaves no recorded success for anyone, which
    // would read as "never synced", and the latch would then hide the
    // real staleness once the load succeeds.
    #[test]
    fn an_unloaded_history_is_not_never_synced() {
        let job = test_job(&["mira"]);
        let mut errors = Vec::new();
        job.select_targets(&mut errors);
        assert!(errors.is_empty(), "{errors:?}");
    }

    // With a snapshot prefix the snap job never creates, every
    // filesystem planned "nothing to do" and the attempt was recorded
    // as a successful sync that had replicated nothing.
    #[test]
    fn an_attempt_with_no_matching_snapshot_anywhere_fails() {
        let err = nothing_to_replicate(3, 3, false, &[], "^arctern_")
            .expect("no filesystem had a matching snapshot");
        assert_eq!(
            err.to_string(),
            "nothing to replicate: none of the 3 filesystem(s) has a snapshot matching \
             \"^arctern_\"; a snap job must create snapshots with the prefix this job filters on"
        );
        assert_eq!(
            classify_peer_attempt(false, true, &[err]).0,
            RunStatus::Error,
            "a dry run with nothing to send must not pass either"
        );

        let err = nothing_to_replicate(0, 0, false, &[], "^arctern_")
            .expect("the filesystem filter matched nothing");
        assert_eq!(
            err.to_string(),
            "nothing to replicate: the filesystem filter matches no dataset"
        );
    }

    #[test]
    fn nothing_to_replicate_only_when_nothing_else_explains_it() {
        assert!(
            nothing_to_replicate(3, 1, false, &[], "^arctern_").is_none(),
            "some filesystems had snapshots to send"
        );
        assert!(
            nothing_to_replicate(3, 3, true, &[], "^arctern_").is_none(),
            "a cancelled attempt is not a misconfiguration"
        );
        let other = [CycleError::AncestorFailed {
            dataset: "tank/a/b".into(),
            ancestor: "tank/a".into(),
        }];
        assert!(nothing_to_replicate(3, 2, false, &other, "^arctern_").is_none());
        assert!(nothing_to_replicate(2, 2, false, &other, "^arctern_").is_none());
    }

    #[test]
    fn datasets_without_snapshots_are_reported_once_and_on_recovery() {
        let watch = UnsnapshottedDatasets::default();
        assert_eq!(
            watch.take_change(vec!["tank/b".into(), "tank/a".into()]),
            Some(vec!["tank/a".to_string(), "tank/b".to_string()])
        );
        assert_eq!(
            watch.take_change(vec!["tank/a".into(), "tank/b".into()]),
            None,
            "the same set in another completion order reported again"
        );
        assert_eq!(watch.take_change(Vec::new()), Some(Vec::new()));
        assert_eq!(watch.take_change(Vec::new()), None);
    }
}
