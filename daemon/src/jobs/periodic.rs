//! The loop shared by snap and prune jobs: run one cycle at startup,
//! then every `interval` measured from the previous cycle's START so
//! the cadence does not drift by the cycle's own duration. A wakeup
//! runs a cycle immediately; each cycle is recorded in `job_runs`.
//!
//! The schedule is kept on the wall clock and checked every `MAX_NAP`:
//! tokio's clock is `CLOCK_MONOTONIC`, which stops while the machine
//! is suspended, so a monotonic day on a laptop can be several days.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arctern_api::{JobKind, JobStatus, RunStatus};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

use super::{CycleErrors, Job, JobContext, PeriodicStatus};

const MAX_NAP: Duration = Duration::from_secs(60);

type Clock = Box<dyn Fn() -> OffsetDateTime + Send + Sync>;

struct Schedule {
    due: OffsetDateTime,
    interval: time::Duration,
}

impl Schedule {
    /// None when the cycle is due.
    fn nap(&mut self, now: OffsetDateTime) -> Option<Duration> {
        if now >= self.due {
            return None;
        }
        // A wall clock stepped backwards would otherwise push the run
        // out by the size of the step.
        self.due = self.due.min(now + self.interval);
        Some(Duration::try_from(self.due - now).map_or(MAX_NAP, |left| left.min(MAX_NAP)))
    }
}

/// One kind of periodic work.
pub trait Cycle: Send + Sync + 'static {
    const KIND: JobKind;
    fn name(&self) -> &str;
    fn interval(&self) -> Duration;
    /// Err only for failures the operator should see at the job level;
    /// per-dataset failures are accumulated inside and the cycle still
    /// completes the work it can.
    fn run(&self, ctx: &JobContext) -> impl Future<Output = Result<(), CycleErrors>> + Send;
}

pub struct PeriodicJob<C> {
    cycle: C,
    status: Mutex<PeriodicStatus>,
    wakeup: tokio::sync::Notify,
    clock: Clock,
}

impl<C: Cycle> PeriodicJob<C> {
    pub fn new(cycle: C) -> Self {
        Self::with_clock(cycle, Box::new(OffsetDateTime::now_utc))
    }

    fn with_clock(cycle: C, clock: Clock) -> Self {
        Self {
            cycle,
            status: Mutex::new(PeriodicStatus::default()),
            wakeup: tokio::sync::Notify::new(),
            clock,
        }
    }

    fn interval(&self) -> time::Duration {
        time::Duration::try_from(self.cycle.interval()).unwrap_or(time::Duration::ZERO)
    }

    /// Returns the `next_run` it published, so the loop waits for
    /// exactly the instant the operator is shown.
    async fn run_and_record(&self, ctx: &JobContext) -> OffsetDateTime {
        self.status.lock().unwrap().running = true;
        let started = (self.clock)();
        let run_id = match ctx.state.as_ref() {
            Some(pool) => crate::state::job_runs::record_start(
                pool,
                self.cycle.name(),
                started.unix_timestamp(),
            )
            .await
            .ok(),
            None => None,
        };
        let outcome = self.cycle.run(ctx).await;
        let finished_at = (self.clock)().unix_timestamp();
        let (status, message) = match &outcome {
            Ok(()) => (RunStatus::Ok, None),
            Err(e) => (RunStatus::Error, Some(e.to_string())),
        };
        if let (Some(pool), Some(run_id)) = (ctx.state.as_ref(), run_id) {
            let _ = crate::state::job_runs::record_finish(
                pool,
                run_id,
                finished_at,
                status,
                message.as_deref(),
                None,
            )
            .await;
        }
        let next_run = started + self.interval();
        let mut s = self.status.lock().unwrap();
        s.last_run = Some((self.clock)());
        s.next_run = Some(next_run);
        s.last_error = message;
        s.running = false;
        next_run
    }
}

impl<C: Cycle> Job for PeriodicJob<C> {
    fn name(&self) -> &str {
        self.cycle.name()
    }

    fn status(&self) -> JobStatus {
        let status = self.status.lock().unwrap().render(self.cycle.name());
        match C::KIND {
            JobKind::Snap => JobStatus::Snap(status),
            JobKind::Prune => JobStatus::Prune(status),
            JobKind::Push => unreachable!("push is not a periodic job"),
        }
    }

    fn wakeup(&self) {
        self.wakeup.notify_one();
    }

    fn run(
        self: Arc<Self>,
        ctx: JobContext,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let span = info_span!("periodic_job", kind = %C::KIND, name = %self.cycle.name());
        Box::pin(
            async move {
                let mut schedule = Schedule {
                    due: (self.clock)(),
                    interval: self.interval(),
                };
                while !cancel.is_cancelled() {
                    if let Some(nap) = schedule.nap((self.clock)()) {
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(nap) => continue,
                            _ = self.wakeup.notified() => {}
                        }
                    }
                    schedule.due = self.run_and_record(&ctx).await;
                }
            }
            .instrument(span),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zfskit::runner::CommandRunner;

    const DAY: time::Duration = time::Duration::DAY;

    fn t0() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap()
    }

    fn daily_from(started: OffsetDateTime) -> Schedule {
        Schedule {
            due: started + DAY,
            interval: DAY,
        }
    }

    #[test]
    fn not_yet_due_naps_until_due() {
        let mut s = daily_from(t0());
        assert_eq!(
            s.nap(t0() + DAY - time::Duration::seconds(30)),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn due_exactly_runs() {
        let mut s = daily_from(t0());
        assert_eq!(s.nap(t0() + DAY), None);
    }

    // The monotonic deadline did not move while the laptop slept, so
    // waking three days later still waited for a full day awake. After
    // the catch-up run, the next one is a day out, not another run per
    // missed day.
    #[test]
    fn overdue_by_several_intervals_runs_once() {
        let mut s = daily_from(t0());
        let woke = t0() + 4 * DAY;
        assert_eq!(s.nap(woke), None);
        s.due = woke + DAY;
        assert_eq!(s.nap(woke + time::Duration::SECOND), Some(MAX_NAP));
    }

    // One sleep for the whole interval meant a suspend inside it went
    // unnoticed until that sleep ended in monotonic time.
    #[test]
    fn a_long_wait_is_clipped_to_the_cap() {
        let mut s = daily_from(t0());
        assert_eq!(s.nap(t0()), Some(MAX_NAP));
    }

    // Measured from a wall-clock due time, a clock stepped ten days back
    // would have held the job off for eleven days.
    #[test]
    fn a_clock_stepped_back_postpones_at_most_one_interval() {
        let mut s = daily_from(t0());
        let stepped = t0() - 10 * DAY;
        assert_eq!(s.nap(stepped), Some(MAX_NAP));
        assert_eq!(
            s.nap(stepped + DAY - time::Duration::SECOND),
            Some(Duration::from_secs(1))
        );
        assert_eq!(s.nap(stepped + DAY), None);
    }

    struct Counting(Arc<AtomicUsize>);

    impl Cycle for Counting {
        const KIND: JobKind = JobKind::Snap;
        fn name(&self) -> &str {
            "counting"
        }
        fn interval(&self) -> Duration {
            Duration::from_secs(86_400)
        }
        async fn run(&self, _ctx: &JobContext) -> Result<(), CycleErrors> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct FakeRunner;
    #[async_trait::async_trait]
    impl CommandRunner for FakeRunner {
        async fn run(
            &self,
            _cmd: zfskit::runner::Cmd,
        ) -> Result<std::process::Output, std::io::Error> {
            unreachable!()
        }
    }

    // Four days of suspend are four days on the wall clock and nothing
    // on the monotonic one; the job used to wait for a further day awake.
    #[tokio::test(start_paused = true)]
    async fn a_wall_clock_jump_runs_one_cycle_within_one_nap() {
        let runs = Arc::new(AtomicUsize::new(0));
        let wall = Arc::new(Mutex::new(t0()));
        let clock_wall = wall.clone();
        let job = Arc::new(PeriodicJob::with_clock(
            Counting(runs.clone()),
            Box::new(move || *clock_wall.lock().unwrap()),
        ));
        let cancel = CancellationToken::new();
        let task = tokio::spawn(job.clone().run(
            JobContext {
                zfs: zfskit::Zfs::with_runner(FakeRunner),
                state: None,
            },
            cancel.clone(),
        ));

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        *wall.lock().unwrap() += 4 * DAY;
        tokio::time::sleep(MAX_NAP).await;
        assert_eq!(runs.load(Ordering::SeqCst), 2);

        // One catch-up run for the whole gap, not one per missed day.
        tokio::time::sleep(5 * MAX_NAP).await;
        assert_eq!(runs.load(Ordering::SeqCst), 2);

        cancel.cancel();
        task.await.unwrap();
    }
}
