// Push jobs replicate on their own per-target schedule; the 15-minute
// scheduler tick underneath is an implementation detail. These helpers
// derive the two numbers an operator actually wants — when data last
// reached a peer, and when it will next do so — from TargetStatus.

import type { JobStatus, TargetStatus } from '../client'
import { formatDuration } from './format'
import { asPushJob } from './jobs'
import { jobActivity } from './status'

export interface NextSync {
  kind: 'due' | 'at' | 'blocked' | 'manual' | 'paused'
  /** Unix seconds, for kind === 'at'. */
  at?: number
  /** Human reason, for kind === 'blocked'. */
  reason?: string
}

export function lastSync(job: JobStatus): number | null {
  let max: number | null = null
  for (const t of asPushJob(job)?.targets ?? []) {
    if (t.last_success != null && (max == null || t.last_success > max)) max = t.last_success
  }
  return max
}

/** Unix seconds at which an auto target's next sync is due; 0 = now. */
export function targetDueAt(t: TargetStatus): number {
  if (t.next_auto_at != null) return t.next_auto_at
  // A peer daemon behind the proxy may predate next_auto_at.
  if (t.last_success == null || t.auto_interval_secs == null) return 0
  return t.last_success + t.auto_interval_secs
}

export function nextSync(job: JobStatus): NextSync {
  const now = Math.floor(Date.now() / 1000)
  const push = asPushJob(job)
  const auto = (push?.targets ?? []).filter((t) => t.mode === 'auto')
  if (auto.length === 0) return { kind: 'manual' }
  // Pause stops scheduled replication only; manual pushes still run.
  if (push?.paused) return { kind: 'paused' }
  // The scheduler replicates to every due target it can reach, so one
  // that can go now outranks whatever blocks the earliest-due target.
  if (auto.some((t) => t.connected && t.route_auto && targetDueAt(t) <= now)) {
    return { kind: 'due' }
  }
  let best: TargetStatus | null = null
  let bestAt = Number.POSITIVE_INFINITY
  for (const t of auto) {
    const at = targetDueAt(t)
    if (at < bestAt) {
      bestAt = at
      best = t
    }
  }
  if (!best) return { kind: 'manual' }
  // A manual-only active route bars scheduled replication outright, so it
  // is reported before the clock: counting down to a sync that the route
  // will refuse anyway ("next sync in ~1h") is worse than saying why.
  // Unreachability is treated as transient by contrast — the peer may
  // well be back before the target comes due — so it only counts once
  // the sync is actually owed.
  if (best.connected && !best.route_auto) {
    return {
      kind: 'blocked',
      reason: best.route ? `manual-only route (${best.route}) active` : 'manual-only route active',
    }
  }
  if (bestAt > now) return { kind: 'at', at: bestAt }
  if (best.connected) return { kind: 'due' }
  return { kind: 'blocked', reason: `${best.peer} unreachable` }
}

export function formatLastSync(job: JobStatus): string {
  const ts = lastSync(job)
  if (ts == null) return 'never'
  const s = Math.max(0, Math.floor(Date.now() / 1000) - ts)
  return `${formatDuration(s)} ago`
}

export function formatNextSync(job: JobStatus): string {
  const n = nextSync(job)
  switch (n.kind) {
    case 'due':
      return 'due now'
    case 'at':
      return `in ~${formatDuration((n.at ?? 0) - Math.floor(Date.now() / 1000))}`
    case 'blocked':
      return n.reason ?? 'blocked'
    case 'manual':
      return 'on Send now'
    case 'paused':
      return 'paused until resumed'
  }
}

/**
 * The "Next sync" cell. Three surfaces rendered
 * `running ? 'replicating now' : formatNextSync(j)`, which called every
 * running cycle a transfer — including the planning phase and cycles that
 * find nothing to send.
 */
export function formatSyncState(job: JobStatus): string {
  switch (jobActivity(job)) {
    case 'sending':
      return 'replicating now'
    case 'checking':
      return 'checking for changes'
    case 'idle':
      return formatNextSync(job)
  }
}
