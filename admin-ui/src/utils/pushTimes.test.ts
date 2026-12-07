import { describe, expect, it } from 'vite-plus/test'
import type { TargetStatus } from '../client'
import type { PushJob } from './jobs'
import { formatNextSync, formatSyncState, lastSync, nextSync } from './pushTimes'

const HOUR = 3600
const now = () => Math.floor(Date.now() / 1000)

function target(overrides: Partial<TargetStatus> = {}): TargetStatus {
  return {
    peer: 'mira',
    mode: 'auto',
    connected: true,
    route: 'lan',
    route_auto: true,
    manual_queued: false,
    auto_interval_secs: HOUR,
    last_success: now() - 10,
    ...overrides,
  }
}

function job(targets: TargetStatus[]): PushJob {
  return {
    name: 'push_to_mira',
    kind: 'push',
    last_run: null,
    next_run: null,
    last_error: null,
    running: false,
    paused: false,
    cancellable: false,
    transfers: [],
    targets,
  }
}

describe('nextSync', () => {
  it('counts down when the route permits scheduled replication', () => {
    expect(nextSync(job([target()])).kind).toBe('at')
  })

  it('is due once the interval has elapsed', () => {
    expect(nextSync(job([target({ last_success: now() - 2 * HOUR })])).kind).toBe('due')
  })

  // A manual-only route refuses scheduled sync whatever the clock says,
  // so counting down to one would promise something that cannot happen.
  it('reports the manual-only route before the clock, not after it', () => {
    const n = nextSync(job([target({ route: 'wg', route_auto: false })]))
    expect(n.kind).toBe('blocked')
    expect(n.reason).toContain('wg')
    expect(formatNextSync(job([target({ route: 'wg', route_auto: false })]))).toContain('wg')
  })

  // Unreachability is transient: the peer may reconnect before the
  // target comes due, so it only blocks a sync that is already owed.
  it('keeps counting down while a not-yet-due peer is unreachable', () => {
    expect(nextSync(job([target({ connected: false })])).kind).toBe('at')
  })

  it('reports an unreachable peer once the sync is owed', () => {
    const n = nextSync(job([target({ connected: false, last_success: now() - 2 * HOUR })]))
    expect(n.kind).toBe('blocked')
    expect(n.reason).toContain('unreachable')
  })

  it('has nothing to schedule when every target is manual', () => {
    expect(nextSync(job([target({ mode: 'manual' })])).kind).toBe('manual')
  })

  // Without its own auto_interval a peer follows the job's interval,
  // which the status did not carry, so the console called it due now.
  it("follows the daemon's due time when the peer has no auto_interval", () => {
    const j = job([
      target({
        auto_interval_secs: undefined,
        last_success: now() - 300,
        next_auto_at: now() + 55 * 60,
      }),
    ])
    expect(nextSync(j).kind).toBe('at')
    expect(formatSyncState(j)).toBe('in ~55m')
  })

  // An operator Stop anchors the schedule on the Stop time, not on the
  // last success, so the target is not due for a whole cadence.
  it('follows the daemon after an operator stop', () => {
    const at = now() + HOUR - 60
    const n = nextSync(
      job([
        target({
          last_success: now() - 2 * HOUR,
          last_attempt: now() - 60,
          last_outcome: 'cancelled',
          next_auto_at: at,
        }),
      ]),
    )
    expect(n).toEqual({ kind: 'at', at })
  })

  // A peer daemon reached through the proxy may be an older build.
  it('falls back to last_success + auto_interval_secs without next_auto_at', () => {
    const last = now() - 10
    expect(nextSync(job([target({ last_success: last })]))).toEqual({ kind: 'at', at: last + HOUR })
    expect(nextSync(job([target({ last_success: now() - 2 * HOUR })])).kind).toBe('due')
  })

  // The scheduler replicates to B; judging the job by the earliest-due
  // target A reported the manual-only route instead.
  it('is due when any target can sync now, whatever blocks the earliest one', () => {
    const n = nextSync(
      job([
        target({
          peer: 'a',
          route: 'wg',
          route_auto: false,
          last_success: undefined,
          next_auto_at: 0,
        }),
        target({ peer: 'b', last_success: now() - 2 * HOUR, next_auto_at: now() - HOUR }),
      ]),
    )
    expect(n.kind).toBe('due')
  })
})

describe('nextSync on a paused job', () => {
  // The daemon skips every auto target while paused, so a due target
  // will not sync until the job is resumed.
  it('does not call a due target due now', () => {
    const j = job([target({ last_success: now() - 2 * HOUR })])
    j.paused = true
    expect(nextSync(j).kind).toBe('paused')
    expect(formatSyncState(j)).not.toContain('due now')
    expect(formatSyncState(j)).toContain('paused')
  })

  it('keeps the Send now wording when every target is manual', () => {
    const j = job([target({ mode: 'manual' })])
    j.paused = true
    expect(formatNextSync(j)).toBe('on Send now')
  })

  it('is unchanged for a job that is not paused', () => {
    expect(formatSyncState(job([target({ last_success: now() - 2 * HOUR })]))).toBe('due now')
  })
})

describe('lastSync', () => {
  it('takes the most recent success across targets', () => {
    const recent = now() - 5
    expect(
      lastSync(
        job([target({ last_success: now() - 900 }), target({ peer: 'x', last_success: recent })]),
      ),
    ).toBe(recent)
  })

  it('is null before anything has ever synced', () => {
    expect(lastSync(job([target({ last_success: undefined })]))).toBeNull()
  })
})

describe('formatSyncState', () => {
  it('reports a real transfer as replicating', () => {
    const j = job([target()])
    j.running = true
    j.transfers = [
      {
        dataset: 'novafs/arch0/data/root',
        peer: 'mira',
        kind: 'incremental',
        bytes_sent: 1,
        started_at: 0,
        phase: 'sending',
        phase_since: 0,
      },
    ]
    expect(formatSyncState(j)).toBe('replicating now')
  })

  // A cycle that is planning, or that found nothing to send, is running
  // without any transfer — the card used to call that "replicating now".
  it('does not claim replication while the cycle is still deciding', () => {
    const j = job([target()])
    j.running = true
    j.transfers = []
    expect(formatSyncState(j)).toBe('checking for changes')
  })

  it('falls back to the schedule when idle', () => {
    expect(formatSyncState(job([target()]))).toBe(formatNextSync(job([target()])))
  })
})
