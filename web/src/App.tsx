import { For, Show, createEffect, createMemo, createResource, createSignal, onCleanup } from 'solid-js'
import {
  type ActorMeta,
  type LabelEvent,
  type LabelTarget,
  type LabelerValue,
  type OriginStatus,
  fetchAllOrigins,
  fetchLabelTargets,
  fetchLabelerValues,
  fetchOrigin,
  fetchProfiles,
  fetchStats,
  fetchSubjectEvents,
  resolveHandle,
} from './api'
import { encodeDid, fmtCompact, fmtFull, fmtRelTime, hostOf, shortDid, shortSubject } from './format'

type Theme = 'light' | 'dark'
type StatusBucket = 'all' | 'quiet' | 'catching' | 'unreachable'

function statusText(status?: string): string {
  switch (status) {
    case 'quiet':
      return 'Up to date'
    case 'active':
    case 'pending':
      return 'Catching up'
    case 'backoff':
    case 'deferred':
      return 'Unreachable'
    default:
      return ''
  }
}

function basisText(basis?: string): string {
  switch (basis) {
    case 'start':
      return 'Full history'
    case 'retained':
      return 'Recent history'
    default:
      return ''
  }
}

function isBehindHead(o?: OriginStatus | null): boolean {
  if (!o || o.cursor <= 0 || !o.knownUpstreamSeq || o.knownUpstreamSeq <= o.cursor) return false
  const gap = o.knownUpstreamSeq - o.cursor
  return gap > 1000 && o.cursor / o.knownUpstreamSeq < 0.99
}

function effectiveStatus(o?: OriginStatus | null): string {
  if (!o) return ''
  if (o.status === 'quiet' && isBehindHead(o)) return 'active'
  if (o.status === 'active' && o.cursor > 0 && o.knownUpstreamSeq && !isBehindHead(o)) return 'quiet'
  return o.status
}

function backfillPct(o?: OriginStatus | null): number | null {
  if (!o || o.cursor <= 0 || !o.knownUpstreamSeq || o.knownUpstreamSeq <= o.cursor) return null
  if (!isBehindHead(o)) return null
  return Math.min(99, Math.max(0, Math.floor((o.cursor / o.knownUpstreamSeq) * 100)))
}

function statusLabelFor(o?: OriginStatus | null): string {
  const st = effectiveStatus(o)
  const label = statusText(st)
  if (st === 'active') {
    const pct = backfillPct(o)
    if (pct !== null) return `${label} · ${pct}%`
  }
  return label
}

function matchesStatusBucket(status: string, bucket: StatusBucket): boolean {
  if (bucket === 'all') return true
  if (bucket === 'quiet') return status === 'quiet'
  if (bucket === 'catching') return status === 'active' || status === 'pending'
  return status === 'backoff' || status === 'deferred'
}

// Parse a handle, DID, AT-URI, or bsky.app profile/post/list URL into a subject.
async function parseLookupInput(raw: string): Promise<string> {
  const input = raw.trim()
  if (input.startsWith('did:') || input.startsWith('at://')) return input

  // Support bsky.app links: /profile/<actor>, /profile/<actor>/post/<rkey>, /profile/<actor>/lists/<rkey>
  if (/^https?:\/\//i.test(input)) {
    const url = new URL(input)
    const parts = url.pathname.split('/').filter(Boolean)
    if (parts[0] === 'profile' && parts[1]) {
      const actor = decodeURIComponent(parts[1])
      const did = actor.startsWith('did:') ? actor : await resolveHandle(actor)
      if (parts[2] === 'post' && parts[3]) return `at://${did}/app.bsky.feed.post/${parts[3]}`
      if (parts[2] === 'lists' && parts[3]) return `at://${did}/app.bsky.graph.list/${parts[3]}`
      return did
    }
    throw new Error('Unsupported link')
  }

  return resolveHandle(input)
}

function ActorAvatar(props: { src?: string; label: string }) {
  const initial = () => props.label.replace(/^@/, '').slice(0, 1) || '?'
  return (
    <Show
      when={props.src}
      fallback={
        <span class="avatar avatar-fallback" aria-hidden="true">
          {initial()}
        </span>
      }
    >
      {(src) => <img class="avatar" src={src()} alt="" />}
    </Show>
  )
}

function initialTheme(): Theme {
  if (typeof window === 'undefined') return 'light'
  const saved = window.localStorage.getItem('labelview-theme')
  if (saved === 'light' || saved === 'dark') return saved
  return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'
}

export function App() {
  const [theme, setTheme] = createSignal<Theme>(initialTheme())
  const [refreshTick, setRefreshTick] = createSignal(0)
  const [profiles, setProfiles] = createSignal<Record<string, ActorMeta>>({})

  const [stats] = createResource(refreshTick, () => fetchStats())
  const [origins] = createResource(refreshTick, () => fetchAllOrigins())

  const [statusFilter, setStatusFilter] = createSignal<StatusBucket>('all')
  const [dirSearch, setDirSearch] = createSignal('')
  const [dirLimit, setDirLimit] = createSignal(25)

  const [selectedLabeler, setSelectedLabeler] = createSignal<string | null>(null)
  const [selectedValue, setSelectedValue] = createSignal<string | null>(null)

  const [labelerOrigin] = createResource(selectedLabeler, async (did) => {
    try {
      const res = await fetchOrigin(did)
      return res.origins[0] ?? null
    } catch {
      return null
    }
  })

  const [labelerValues] = createResource(selectedLabeler, async (did) => {
    const res = await fetchLabelerValues(did, 50)
    return res.values
  })

  const [activeTargets] = createResource(
    () => {
      const l = selectedLabeler()
      const v = selectedValue()
      return l && v ? { labeler: l, value: v } : null
    },
    async (pair) => {
      const res = await fetchLabelTargets(pair.labeler, pair.value, 25)
      return res.targets
    },
  )

  const [lookupInput, setLookupInput] = createSignal('')
  const [lookupBusy, setLookupBusy] = createSignal(false)
  const [lookupError, setLookupError] = createSignal<string | null>(null)
  const [lookupResult, setLookupResult] = createSignal<{ subject: string; events: LabelEvent[] } | null>(null)

  const [apiOpen, setApiOpen] = createSignal(false)
  const [apiCopied, setApiCopied] = createSignal<string | null>(null)
  const [apiTryId, setApiTryId] = createSignal<string | null>(null)
  const [apiTryBusy, setApiTryBusy] = createSignal(false)
  const [apiTryOutput, setApiTryOutput] = createSignal<string | null>(null)

  createEffect(() => {
    if (!apiOpen()) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setApiOpen(false)
    }
    window.addEventListener('keydown', onKey)
    onCleanup(() => window.removeEventListener('keydown', onKey))
  })

  const apiEndpoints = createMemo(() => {
    const sampleLabeler = selectedLabeler() || 'did:plc:6ebfnuunfngxfw3rth3ewojw'
    const sampleValue = selectedValue() || 'fucked-up-replyref'
    const sampleSubject = lookupResult()?.subject || 'did:plc:ewvi7nxzyoun6zhxrhs64oiz'
    return [
      {
        id: 'stats',
        path: '/stats',
        example: '/stats',
        desc: 'Summary totals, sync status, top labelers, and top labels.',
      },
      {
        id: 'subject-events',
        path: '/xrpc/town.aly.labelview.getSubjectEvents',
        example: `/xrpc/town.aly.labelview.getSubjectEvents?subject=${encodeURIComponent(sampleSubject)}&limit=10`,
        desc: 'All labels applied to or removed from an account DID or record AT-URI.',
      },
      {
        id: 'label-targets',
        path: '/xrpc/town.aly.labelview.getLabelTargets',
        example: `/xrpc/town.aly.labelview.getLabelTargets?labeler=${encodeURIComponent(sampleLabeler)}&value=${encodeURIComponent(sampleValue)}&limit=10`,
        desc: 'Active accounts and records holding a specific label from a labeler.',
      },
      {
        id: 'labeler-values',
        path: '/xrpc/town.aly.labelview.getLabelerValues',
        example: `/xrpc/town.aly.labelview.getLabelerValues?labeler=${encodeURIComponent(sampleLabeler)}&limit=10`,
        desc: 'Distinct label types emitted by a labeler, with counts and timestamps.',
      },
      {
        id: 'labeler-events',
        path: '/xrpc/town.aly.labelview.getLabelerEvents',
        example: `/xrpc/town.aly.labelview.getLabelerEvents?labeler=${encodeURIComponent(sampleLabeler)}&limit=10`,
        desc: 'Recent label events from a labeler, newest first.',
      },
      {
        id: 'labeled-records',
        path: '/xrpc/town.aly.labelview.getLabeledRecords',
        example: `/xrpc/town.aly.labelview.getLabeledRecords?did=${encodeURIComponent(sampleSubject)}&limit=10`,
        desc: 'Labeled records owned by an account across all ATProto collections.',
      },
      {
        id: 'labelers',
        path: '/xrpc/town.aly.labelview.getLabelers',
        example: '/xrpc/town.aly.labelview.getLabelers?limit=10',
        desc: 'Paginated directory of mirrored labelers.',
      },
      {
        id: 'origin-backfill',
        path: '/xrpc/town.aly.labelview.getOriginBackfill',
        example: '/xrpc/town.aly.labelview.getOriginBackfill?limit=10',
        desc: 'Per-labeler sync progress and history coverage.',
      },
    ]
  })

  const copyApiCommand = async (id: string, example: string) => {
    const url = `${window.location.origin}${example}`
    try {
      await navigator.clipboard.writeText(`curl -sS "${url}"`)
      setApiCopied(id)
      window.setTimeout(() => {
        if (apiCopied() === id) setApiCopied(null)
      }, 1600)
    } catch {
      // Clipboard may be unavailable in restricted contexts.
    }
  }

  const tryApiEndpoint = async (id: string, example: string) => {
    if (apiTryId() === id && !apiTryBusy()) {
      setApiTryId(null)
      setApiTryOutput(null)
      return
    }
    setApiTryId(id)
    setApiTryBusy(true)
    setApiTryOutput(null)
    try {
      const res = await fetch(example)
      const data = await res.json()
      setApiTryOutput(JSON.stringify(data, null, 2))
    } catch {
      setApiTryOutput('Request failed.')
    } finally {
      setApiTryBusy(false)
    }
  }

  createEffect(() => {
    const t = theme()
    document.documentElement.dataset.theme = t
    window.localStorage.setItem('labelview-theme', t)
  })

  const timer = window.setInterval(() => setRefreshTick((n) => n + 1), 30_000)
  onCleanup(() => window.clearInterval(timer))

  const mergeProfiles = async (dids: string[]) => {
    const next = await fetchProfiles(dids)
    if (Object.keys(next).length > 0) {
      setProfiles((prev) => ({ ...prev, ...next }))
    }
  }

  createEffect(() => {
    const s = stats()
    if (!s) return
    void mergeProfiles(s.topLabelers.map((l) => l.did))
  })

  createEffect(() => {
    const res = lookupResult()
    if (!res) return
    const dids = res.events.map((e) => e.labelerDid)
    if (res.subject.startsWith('did:')) dids.push(res.subject)
    if (dids.length > 0) void mergeProfiles(dids)
  })

  createEffect(() => {
    const list = activeTargets()
    if (list && list.length > 0) {
      const dids = list.filter((t) => t.subject.startsWith('did:')).map((t) => t.subject)
      if (dids.length > 0) void mergeProfiles(dids)
    }
  })

  const actorLabel = (did: string, fallbackEndpoint?: string) => {
    const p = profiles()[did]
    if (p?.handle) return `@${p.handle}`
    if (fallbackEndpoint) return hostOf(fallbackEndpoint)
    return shortDid(did)
  }

  const totalOrigins = createMemo(() => {
    const map = stats()?.originsByStatus
    if (!map) return 0
    return Object.values(map).reduce((sum, n) => sum + n, 0)
  })

  const catchingUpCount = createMemo(() => {
    const list = origins()
    if (list && list.length > 0) {
      return list.filter((o) => {
        const st = effectiveStatus(o)
        return st === 'active' || st === 'pending'
      }).length
    }
    const st = stats()
    if (!st) return 0
    const active = st.activeOrigins
      ? st.activeOrigins.filter((o) => effectiveStatus(o) === 'active').length
      : (st.originsByStatus.active ?? 0)
    return active + (st.originsByStatus.pending ?? 0)
  })

  const filteredOrigins = createMemo(() => {
    const list = origins() ?? []
    const bucket = statusFilter()
    const q = dirSearch().trim().toLowerCase()
    const profs = profiles()
    return list
      .filter((o) => matchesStatusBucket(effectiveStatus(o), bucket))
      .filter((o) => {
        if (!q) return true
        const p = profs[o.did]
        return (
          o.did.toLowerCase().includes(q) ||
          (o.endpoint ?? '').toLowerCase().includes(q) ||
          (p?.handle ?? '').toLowerCase().includes(q) ||
          (p?.displayName ?? '').toLowerCase().includes(q)
        )
      })
      .sort((a, b) => b.labelsApplied - a.labelsApplied || a.did.localeCompare(b.did))
  })

  const visibleOrigins = createMemo(() => filteredOrigins().slice(0, dirLimit()))

  createEffect(() => {
    const dids = visibleOrigins().map((o) => o.did)
    if (dids.length > 0) void mergeProfiles(dids)
  })

  const inspectLabeler = (did: string) => {
    setSelectedLabeler(did)
    setSelectedValue(null)
    void mergeProfiles([did])
    window.requestAnimationFrame(() => {
      document.getElementById('labeler-inspector')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' })
    })
  }

  const runLookup = async (e: SubmitEvent) => {
    e.preventDefault()
    const raw = lookupInput().trim()
    if (!raw) return
    setLookupBusy(true)
    setLookupError(null)
    try {
      const subject = await parseLookupInput(raw)
      const evRes = await fetchSubjectEvents(subject, 30)
      setLookupResult({ subject, events: evRes.events })
      if (subject.startsWith('did:') && (origins() ?? []).some((o) => o.did === subject)) {
        setSelectedLabeler(subject)
        setSelectedValue(null)
      }
    } catch {
      setLookupError("Couldn't find that. Check the handle or link and try again.")
      setLookupResult(null)
    } finally {
      setLookupBusy(false)
    }
  }

  const maxTopLabeler = createMemo(() => Math.max(1, ...(stats()?.topLabelers.map((l) => l.appliedCount) ?? [1])))
  const maxTopValue = createMemo(() => Math.max(1, ...(stats()?.topValues.map((v) => v.appliedCount) ?? [1])))
  const maxSelectedValue = createMemo(() =>
    Math.max(1, ...(labelerValues()?.map((v) => v.appliedCount + v.negatedCount) ?? [1])),
  )

  return (
    <main class="shell">
      {/* 1. Frameless header */}
      <header class="topbar">
        <div class="brand">
          <div class="brand-mark" aria-hidden="true">
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none">
              <path
                d="M4 6.5A2.5 2.5 0 0 1 6.5 4h5.09a2.5 2.5 0 0 1 1.77.73l6.91 6.91a2.5 2.5 0 0 1 0 3.54l-5.09 5.09a2.5 2.5 0 0 1-3.54 0l-6.91-6.91A2.5 2.5 0 0 1 4 11.59V6.5Z"
                fill="currentColor"
              />
              <circle cx="8.75" cy="8.75" r="1.75" fill="#d94f8a" />
            </svg>
          </div>
          <div>
            <h1>labelview</h1>
            <p>Labels across the Atmosphere</p>
          </div>
        </div>

        <div class="topbar-actions">
          <Show when={stats()}>
            {(s) => (
              <span class="live-pill" title={`Last update ${fmtRelTime(s().relay.lastFrameAt)}`}>
                <span class="live-dot" />
                Live
              </span>
            )}
          </Show>
          <button
            class="btn btn-icon"
            type="button"
            onClick={() => setTheme((t) => (t === 'light' ? 'dark' : 'light'))}
            aria-label={theme() === 'light' ? 'Switch to dark mode' : 'Switch to light mode'}
          >
            {theme() === 'light' ? '☾' : '☀'}
          </button>
          <a
            class="btn btn-icon"
            href="https://github.com/alyraffauf/labelview"
            target="_blank"
            rel="noreferrer"
            aria-label="labelview on GitHub"
          >
            <svg width="16" height="16" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
              <path d="M12 2C6.48 2 2 6.58 2 12.26c0 4.54 2.87 8.39 6.84 9.75.5.09.68-.22.68-.49 0-.24-.01-.88-.01-1.73-2.78.62-3.37-1.37-3.37-1.37-.45-1.18-1.11-1.5-1.11-1.5-.91-.64.07-.63.07-.63 1 .07 1.53 1.06 1.53 1.06.89 1.56 2.34 1.11 2.91.85.09-.66.35-1.11.63-1.37-2.22-.26-4.55-1.14-4.55-5.08 0-1.12.39-2.04 1.03-2.76-.1-.26-.45-1.3.1-2.71 0 0 .84-.28 2.75 1.05A9.3 9.3 0 0 1 12 6.84c.85 0 1.71.12 2.51.35 1.91-1.33 2.75-1.05 2.75-1.05.55 1.41.2 2.45.1 2.71.64.72 1.03 1.64 1.03 2.76 0 3.95-2.34 4.82-4.57 5.07.36.32.68.94.68 1.9 0 1.37-.01 2.48-.01 2.82 0 .27.18.59.69.49A10.02 10.02 0 0 0 22 12.26C22 6.58 17.52 2 12 2Z" />
            </svg>
          </a>
        </div>
      </header>

      <Show when={stats.error}>
        <div class="error-banner">Can&apos;t reach labelview right now. Retrying…</div>
      </Show>

      {/* 2. Frameless hero with lookup & inline stats */}
      <section class="hero">
        <h2>See who&apos;s labeling what.</h2>
        <form class="hero-form" onSubmit={runLookup}>
          <input
            class="hero-input"
            type="text"
            placeholder="Search a handle, DID, or post link"
            value={lookupInput()}
            onInput={(e) => setLookupInput(e.currentTarget.value)}
          />
          <button class="btn btn-primary" type="submit" disabled={lookupBusy()}>
            {lookupBusy() ? 'Looking…' : 'Look up'}
          </button>
        </form>

        <Show when={lookupError()}>
          <div class="error-banner" style={{ width: '100%', 'max-width': '620px' }}>
            {lookupError()}
          </div>
        </Show>

        <Show when={stats()}>
          {(s) => (
            <div class="stats nums" aria-label="Index totals">
              <span
                class="stat"
                title={`${fmtFull(s().totalAppliedEvents)} applied · ${fmtFull(s().totalNegatedEvents)} removed`}
              >
                <b>{fmtCompact(s().totalAppliedEvents + s().totalNegatedEvents)}</b>
                <span>labels</span>
              </span>
              <span class="stat">
                <b>{fmtFull(totalOrigins())}</b>
                <span>labelers</span>
              </span>
              <span class="stat">
                <b>{fmtFull(s().totalLabelerValues)}</b>
                <span>label types</span>
              </span>
            </div>
          )}
        </Show>

        <Show when={catchingUpCount() > 0}>
          <div class="note">
            Still catching up with <strong>{fmtFull(catchingUpCount())}</strong>{' '}
            {catchingUpCount() === 1 ? 'labeler' : 'labelers'}, so some counts are still filling in.
            <details class="note-details">
              <summary>How complete is this?</summary>
              <p>
                labelview reads every labeler directly and keeps listening for new labels. Most labelers share their
                full history. Some only keep recent labels, so older ones can&apos;t be recovered. Labelers that have
                gone offline are retried quietly in the background.
              </p>
            </details>
          </div>
        </Show>
      </section>

      {/* 3a. Lookup results (only when present) */}
      <Show when={lookupResult()}>
        {(res) => {
          const subjectDisplay = () =>
            res().subject.startsWith('did:') ? actorLabel(res().subject) : shortSubject(res().subject).label
          return (
            <section class="card">
              <div class="card-header">
                <h2 class="card-title" title={res().subject}>
                  {subjectDisplay()}
                </h2>
                <button
                  class="btn btn-icon"
                  type="button"
                  onClick={() => setLookupResult(null)}
                  aria-label="Close lookup results"
                >
                  ×
                </button>
              </div>
              <Show
                when={res().events.length > 0}
                fallback={<div class="empty">No labels on this one. Nice.</div>}
              >
                <div class="target-list">
                  <For each={res().events.slice(0, 15)}>
                    {(ev) => (
                      <div class="target-row">
                        <div class="bar-left">
                          <span class={`pill mono ${ev.negated ? 'pill-backoff' : 'pill-accent'}`}>
                            {ev.negated ? '− ' : ''}
                            {ev.value}
                          </span>
                          <span class="muted">
                            by{' '}
                            <button
                              class="link-btn"
                              type="button"
                              onClick={() => inspectLabeler(ev.labelerDid)}
                            >
                              {actorLabel(ev.labelerDid)}
                            </button>
                          </span>
                        </div>
                        <span class="muted nums" title={ev.createdAt}>
                          {fmtRelTime(ev.createdAt)}
                        </span>
                      </div>
                    )}
                  </For>
                </div>
              </Show>
            </section>
          )
        }}
      </Show>

      {/* 3b. Labeler inspector (only when a labeler is selected) */}
      <Show when={selectedLabeler()}>
        {(did) => {
          const handleOrHost = () => actorLabel(did(), labelerOrigin()?.endpoint)
          const title = () => profiles()[did()]?.displayName || handleOrHost()
          const basis = () => basisText(labelerOrigin()?.historyBasis)
          return (
            <section id="labeler-inspector" class="card inspector">
              <div class="card-header">
                <div class="bar-left">
                  <ActorAvatar src={profiles()[did()]?.avatar} label={title()} />
                  <div>
                    <h2 class="card-title" title={did()}>
                      {title()}
                    </h2>
                    <p class="card-sub" title={did()}>
                      {handleOrHost()}
                      <Show when={labelerOrigin()}>
                        {(orig) => (
                          <>
                            {' · '}
                            <span class={`dot dot-${effectiveStatus(orig())}`} aria-hidden="true" />
                            {statusLabelFor(orig())}
                          </>
                        )}
                      </Show>
                      <Show when={basis()}>{(b) => <> · {b()}</>}</Show>
                    </p>
                  </div>
                </div>
                <div class="topbar-actions">
                  <a
                    class="btn"
                    href={`https://bsky.app/profile/${encodeDid(did())}`}
                    target="_blank"
                    rel="noreferrer"
                  >
                    View on Bluesky ↗
                  </a>
                  <button
                    class="btn btn-icon"
                    type="button"
                    onClick={() => setSelectedLabeler(null)}
                    aria-label="Close"
                  >
                    ×
                  </button>
                </div>
              </div>

              <div class="two-col">
                <div>
                  <div class="col-label">Labels</div>
                  <Show when={!labelerValues.loading} fallback={<div class="empty">Loading…</div>}>
                    <Show
                      when={(labelerValues()?.length ?? 0) > 0}
                      fallback={<div class="empty">No labels from this labeler yet.</div>}
                    >
                      <div class="bar-list">
                        <For each={labelerValues()?.slice(0, 20)}>
                          {(v: LabelerValue) => {
                            const total = v.appliedCount + v.negatedCount
                            const pct = Math.max(3, (total / maxSelectedValue()) * 100)
                            return (
                              <button
                                type="button"
                                class={`bar-row ${selectedValue() === v.value ? 'selected' : ''}`}
                                onClick={() => setSelectedValue(v.value)}
                              >
                                <span class="bar-fill" style={{ width: `${pct}%` }} />
                                <span class="bar-left">
                                  <span class="bar-name mono">{v.value}</span>
                                </span>
                                <span class="bar-right nums">
                                  <span class="bar-count">{fmtCompact(v.appliedCount)}</span>
                                  <span class="bar-meta">{fmtRelTime(v.latestActivityAt)}</span>
                                </span>
                              </button>
                            )
                          }}
                        </For>
                      </div>
                    </Show>
                  </Show>
                </div>

                <div>
                  <div class="col-label">
                    {selectedValue() ? `Currently labeled “${selectedValue()}”` : 'Currently labeled'}
                  </div>
                  <Show
                    when={selectedValue()}
                    fallback={<div class="empty">Pick a label to see who has it.</div>}
                  >
                    <Show when={!activeTargets.loading} fallback={<div class="empty">Loading…</div>}>
                      <Show
                        when={(activeTargets()?.length ?? 0) > 0}
                        fallback={<div class="empty">Nobody has this label right now.</div>}
                      >
                        <div class="target-list">
                          <For each={activeTargets()}>
                            {(t: LabelTarget) => {
                              const info = shortSubject(t.subject)
                              const display = t.subject.startsWith('did:') ? actorLabel(t.subject) : info.label
                              return (
                                <div class="target-row">
                                  <div class="bar-left">
                                    <span class="pill pill-tag">{info.kind}</span>
                                    <Show
                                      when={info.bskyUrl}
                                      fallback={
                                        <a href={info.pdslsUrl} target="_blank" rel="noreferrer">
                                          {display}
                                        </a>
                                      }
                                    >
                                      {(href) => (
                                        <a href={href()} target="_blank" rel="noreferrer">
                                          {display}
                                        </a>
                                      )}
                                    </Show>
                                  </div>
                                  <span class="muted nums" title={t.latestActivityAt}>
                                    {fmtRelTime(t.latestActivityAt)}
                                  </span>
                                </div>
                              )
                            }}
                          </For>
                        </div>
                      </Show>
                    </Show>
                  </Show>
                </div>
              </div>
            </section>
          )
        }}
      </Show>

      {/* 4. Two charts */}
      <section class="two-col">
        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Top labelers</h2>
          </div>
          <Show when={!stats.loading} fallback={<div class="empty">Loading…</div>}>
            <div class="bar-list">
              <For each={stats()?.topLabelers}>
                {(l) => {
                  const pct = Math.max(3, (l.appliedCount / maxTopLabeler()) * 100)
                  const avatar = () => profiles()[l.did]?.avatar
                  return (
                    <button
                      type="button"
                      class={`bar-row ${selectedLabeler() === l.did ? 'selected' : ''}`}
                      onClick={() => inspectLabeler(l.did)}
                    >
                      <span class="bar-fill" style={{ width: `${pct}%` }} />
                      <span class="bar-left">
                        <ActorAvatar src={avatar()} label={actorLabel(l.did, l.endpoint)} />
                        <span class="bar-name">{actorLabel(l.did, l.endpoint)}</span>
                      </span>
                      <span class="bar-right nums">
                        <span class="bar-count" title={fmtFull(l.appliedCount)}>
                          {fmtCompact(l.appliedCount)}
                        </span>
                        <span class="bar-meta">
                          {l.valueCount} {l.valueCount === 1 ? 'label' : 'labels'}
                        </span>
                      </span>
                    </button>
                  )
                }}
              </For>
            </div>
          </Show>
        </div>

        <div class="card">
          <div class="card-header">
            <h2 class="card-title">Top labels</h2>
          </div>
          <Show when={!stats.loading} fallback={<div class="empty">Loading…</div>}>
            <div class="bar-list">
              <For each={stats()?.topValues}>
                {(v) => {
                  const pct = Math.max(3, (v.appliedCount / maxTopValue()) * 100)
                  return (
                    <div class="bar-row">
                      <span class="bar-fill alt" style={{ width: `${pct}%` }} />
                      <span class="bar-left">
                        <span class="bar-name mono">{v.value}</span>
                      </span>
                      <span class="bar-right nums">
                        <span class="bar-count" title={fmtFull(v.appliedCount)}>
                          {fmtCompact(v.appliedCount)}
                        </span>
                        <span class="bar-meta">
                          {v.labelerCount} {v.labelerCount === 1 ? 'labeler' : 'labelers'}
                        </span>
                      </span>
                    </div>
                  )
                }}
              </For>
            </div>
          </Show>
        </div>
      </section>

      {/* 5. All labelers directory */}
      <section class="card">
        <div class="card-header">
          <div>
            <h2 class="card-title">All labelers</h2>
            <p class="card-sub nums">
              {fmtFull(filteredOrigins().length)} {filteredOrigins().length === 1 ? 'labeler' : 'labelers'}
              <Show when={filteredOrigins().length > visibleOrigins().length}>
                {' · '}showing {visibleOrigins().length}
              </Show>
            </p>
          </div>
          <div class="tabs" role="tablist" aria-label="Filter labelers by status">
            <For
              each={[
                { id: 'all' as StatusBucket, label: 'All' },
                { id: 'quiet' as StatusBucket, label: 'Up to date' },
                { id: 'catching' as StatusBucket, label: 'Catching up' },
                { id: 'unreachable' as StatusBucket, label: 'Unreachable' },
              ]}
            >
              {(st) => (
                <button
                  type="button"
                  class={`tab ${statusFilter() === st.id ? 'active' : ''}`}
                  onClick={() => {
                    setStatusFilter(st.id)
                    setDirLimit(25)
                  }}
                >
                  {st.label}
                </button>
              )}
            </For>
          </div>
        </div>

        <input
          class="input"
          type="search"
          placeholder="Filter by name or handle"
          value={dirSearch()}
          onInput={(e) => {
            setDirSearch(e.currentTarget.value)
            setDirLimit(25)
          }}
        />

        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Labeler</th>
                <th>Labels</th>
                <th class="hide-sm">Last label</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              <For each={visibleOrigins()}>
                {(o: OriginStatus) => (
                  <tr tabIndex={0} onClick={() => inspectLabeler(o.did)} onKeyDown={(e) => e.key === 'Enter' && inspectLabeler(o.did)}>
                    <td>
                      <div class="bar-left">
                        <ActorAvatar src={profiles()[o.did]?.avatar} label={actorLabel(o.did, o.endpoint)} />
                        <div>
                          <div style={{ 'font-weight': 600 }}>{actorLabel(o.did, o.endpoint)}</div>
                          <Show when={o.endpoint}>
                            <div class="muted" style={{ 'font-size': '0.76rem' }}>
                              {hostOf(o.endpoint)}
                            </div>
                          </Show>
                        </div>
                      </div>
                    </td>
                    <td class="nums" style={{ 'font-weight': 700 }} title={fmtFull(o.labelsApplied)}>
                      {fmtCompact(o.labelsApplied)}
                    </td>
                    <td class="muted nums hide-sm" title={o.lastEventAt}>
                      {fmtRelTime(o.lastEventAt)}
                    </td>
                    <td class="status-cell" title={o.lastError || undefined}>
                      <span class={`dot dot-${effectiveStatus(o)}`} aria-hidden="true" />
                      {statusLabelFor(o)}
                    </td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <Show when={origins.loading}>
            <div class="empty">Loading…</div>
          </Show>
          <Show when={!origins.loading && visibleOrigins().length === 0}>
            <div class="empty">No labelers match.</div>
          </Show>
        </div>

        <Show when={filteredOrigins().length > dirLimit()}>
          <div style={{ 'margin-top': '14px', 'text-align': 'center' }}>
            <button class="btn" type="button" onClick={() => setDirLimit((n) => n + 50)}>
              Show more
            </button>
          </div>
        </Show>
      </section>

      <footer class="footer">
        <strong>labelview</strong> ·{' '}
        <button type="button" class="footer-link" onClick={() => setApiOpen(true)}>
          API
        </button>{' '}
        ·{' '}
        <a href="https://github.com/alyraffauf/labelview" target="_blank" rel="noreferrer">
          Source
        </a>
      </footer>

      <Show when={apiOpen()}>
        <div
          class="modal-backdrop"
          role="presentation"
          onClick={(e) => {
            if (e.target === e.currentTarget) setApiOpen(false)
          }}
        >
          <section class="modal card" role="dialog" aria-modal="true" aria-labelledby="api-modal-title">
            <div class="modal-head">
              <div>
                <h2 id="api-modal-title" class="card-title">
                  API
                </h2>
                <div class="muted" style={{ 'font-size': '0.84rem', 'margin-top': '2px' }}>
                  Public, read-only JSON and XRPC endpoints. No auth required.
                </div>
              </div>
              <button
                type="button"
                class="btn btn-icon"
                aria-label="Close"
                onClick={() => setApiOpen(false)}
              >
                ×
              </button>
            </div>

            <div class="api-list">
              <For each={apiEndpoints()}>
                {(ep) => (
                  <div class="api-item">
                    <div class="api-row">
                      <div class="api-info">
                        <div class="api-path mono">
                          <span class="api-method">GET</span> {ep.path}
                        </div>
                        <div class="api-desc">{ep.desc}</div>
                      </div>
                      <div class="api-actions">
                        <button
                          type="button"
                          class={`btn btn-sm ${apiTryId() === ep.id ? 'btn-primary' : ''}`}
                          onClick={() => tryApiEndpoint(ep.id, ep.example)}
                        >
                          {apiTryId() === ep.id ? 'Hide' : 'Try'}
                        </button>
                        <button
                          type="button"
                          class="btn btn-sm"
                          onClick={() => copyApiCommand(ep.id, ep.example)}
                        >
                          {apiCopied() === ep.id ? 'Copied' : 'Copy curl'}
                        </button>
                      </div>
                    </div>
                    <Show when={apiTryId() === ep.id}>
                      <div class="api-preview">
                        <div class="api-preview-url mono">{ep.example}</div>
                        <pre class="api-code mono">
                          {apiTryBusy() ? 'Loading…' : apiTryOutput()}
                        </pre>
                      </div>
                    </Show>
                  </div>
                )}
              </For>
            </div>

            <div class="modal-foot">
              <a
                href="https://github.com/alyraffauf/labelview#xrpc-api"
                target="_blank"
                rel="noreferrer"
              >
                Full docs &amp; lexicons on GitHub ↗
              </a>
            </div>
          </section>
        </div>
      </Show>
    </main>
  )
}
