const compactFmt = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
const fullFmt = new Intl.NumberFormat('en-US')

export function fmtCompact(n: number | undefined): string {
  if (n === undefined || Number.isNaN(n)) return '0'
  return compactFmt.format(n)
}

export function fmtFull(n: number | undefined): string {
  if (n === undefined || Number.isNaN(n)) return '0'
  return fullFmt.format(n)
}

export function fmtRelTime(iso?: string): string {
  if (!iso) return '—'
  const ts = Date.parse(iso)
  if (Number.isNaN(ts)) return iso
  const diffSec = Math.round((Date.now() - ts) / 1000)
  if (Math.abs(diffSec) < 5) return 'just now'
  const abs = Math.abs(diffSec)
  const suffix = diffSec >= 0 ? 'ago' : 'from now'
  if (abs < 60) return `${abs}s ${suffix}`
  const mins = Math.round(abs / 60)
  if (mins < 60) return `${mins}m ${suffix}`
  const hrs = Math.round(mins / 60)
  if (hrs < 48) return `${hrs}h ${suffix}`
  const days = Math.round(hrs / 24)
  if (days < 60) return `${days}d ${suffix}`
  return new Date(ts).toISOString().slice(0, 10)
}

export function shortDid(did: string): string {
  if (did.length <= 24) return did
  return `${did.slice(0, 14)}…${did.slice(-6)}`
}

export function encodeDid(did: string): string {
  return encodeURIComponent(did).replace(/%3A/g, ':')
}

export function hostOf(endpoint?: string): string {
  if (!endpoint) return '—'
  try {
    return new URL(endpoint.includes('://') ? endpoint : `https://${endpoint}`).host
  } catch {
    return endpoint
  }
}

export function shortSubject(uri: string): { kind: string; label: string; bskyUrl?: string; pdslsUrl: string } {
  if (uri.startsWith('did:')) {
    return {
      kind: 'account',
      label: shortDid(uri),
      bskyUrl: `https://bsky.app/profile/${encodeDid(uri)}`,
      pdslsUrl: `https://pdsls.dev/at://${uri}`,
    }
  }
  const rest = uri.replace(/^at:\/\//, '')
  const parts = rest.split('/')
  const [repo = '', col = '', rkey = ''] = parts
  const pdslsUrl = `https://pdsls.dev/${uri}`
  if (col === 'app.bsky.feed.post' && rkey) {
    return {
      kind: 'post',
      label: `${shortDid(repo)} / ${rkey}`,
      bskyUrl: `https://bsky.app/profile/${encodeDid(repo)}/post/${encodeURIComponent(rkey)}`,
      pdslsUrl,
    }
  }
  if (col === 'app.bsky.graph.list' && rkey) {
    return {
      kind: 'list',
      label: `${shortDid(repo)} / ${rkey}`,
      bskyUrl: `https://bsky.app/profile/${encodeDid(repo)}/lists/${encodeURIComponent(rkey)}`,
      pdslsUrl,
    }
  }
  if (col === 'app.bsky.actor.profile' && rkey === 'self') {
    return {
      kind: 'profile',
      label: shortDid(repo),
      bskyUrl: `https://bsky.app/profile/${encodeDid(repo)}`,
      pdslsUrl,
    }
  }
  return {
    kind: col.split('.').pop() || 'record',
    label: `${shortDid(repo)} / ${col} / ${rkey}`,
    pdslsUrl,
  }
}
