// TikTok Live watcher/capturer (no upload).
// Polls a target handle within an optional time window via zero-WAF TikTok API
// endpoints (api-live/user/room + webcast.tiktokv.com/webcast/room/info) with
// headed-Xvfb Chrome fallback, verifies authenticated cookie health, locks onto
// the highest compatible H.264 stream tier without ABR drift, and captures clean
// video+audio (-sn -dn -c copy) to MKV with per-part keyframe geometry audit.
//
// Usage (inside container):
//   bun /app/tiktok-live-watch.ts <handle> [--until HH:MM] [--max-minutes N] [--poll 15] [--once]
import fs from 'fs'
import path from 'path'
import { spawn, spawnSync } from 'child_process'
import puppeteer from 'puppeteer-core'

export const REQUEST_UA =
  'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36'

export interface ParsedCookie {
  name: string
  value: string
  domain: string
  includeSubdomains: boolean
  path: string
  secure: boolean
  expires: number
  httpOnly: boolean
}

export interface Candidate {
  quality: string
  kind: 'flv' | 'hls'
  url: string
  width: number
  height: number
  pixels: number
  vbitrate: number
  vcodec: string
  level: number
  isAudioOnly: boolean
}

export interface QualityLock {
  quality: string
  width: number
  height: number
  pixels: number
}

export type Probe =
  | { handle: string; roomId: string; status: number; title?: string; candidates: Candidate[]; source: string }
  | { handle: string; roomId: string | null; status: number | null; title?: string; candidates: []; source: string }

export function stripQuery(url: string): string {
  const q = url.indexOf('?')
  return q === -1 ? url : url.slice(0, q)
}

export function parseCookies(fp: string, nowSec = Math.floor(Date.now() / 1000)): ParsedCookie[] {
  const cookies: ParsedCookie[] = []
  if (!fp || !fs.existsSync(fp)) return cookies
  for (let raw of fs.readFileSync(fp, 'utf8').split(/\r?\n/)) {
    raw = raw.trim()
    let httpOnly = false
    if (raw.startsWith('#HttpOnly_')) {
      httpOnly = true
      raw = raw.slice(10)
    }
    if (!raw || raw.startsWith('#')) continue
    const p = raw.split('\t')
    if (p.length !== 7) continue
    const domainRaw = p[0].trim()
    const bare = domainRaw.replace(/^\./, '').toLowerCase()
    if (bare !== 'tiktok.com' && !bare.endsWith('.tiktok.com') && bare !== 'tiktokv.com' && !bare.endsWith('.tiktokv.com')) {
      continue
    }
    const expires = Number(p[4]) || 0
    if (expires > 0 && expires <= nowSec) continue
    const includeSubdomains = String(p[1]).toUpperCase() === 'TRUE' || domainRaw.startsWith('.')
    cookies.push({
      name: p[5],
      value: p[6],
      domain: domainRaw,
      includeSubdomains,
      path: p[2] || '/',
      secure: String(p[3]).toUpperCase() === 'TRUE',
      expires,
      httpOnly,
    })
  }
  return cookies
}

function cookieMatchesHost(c: ParsedCookie, host: string): boolean {
  const target = host.toLowerCase()
  const bare = c.domain.replace(/^\./, '').toLowerCase()
  if (c.includeSubdomains || c.domain.startsWith('.')) {
    return target === bare || target.endsWith(`.${bare}`)
  }
  return target === bare
}

export function buildCookieHeaderForHost(cookies: ParsedCookie[], host: string): string {
  // Prefer exact host matches and more specific domains when a cookie name appears twice (e.g. msToken).
  const matched = cookies
    .filter((c) => cookieMatchesHost(c, host))
    .sort((a, b) => {
      const aExact = !a.includeSubdomains && !a.domain.startsWith('.') ? 1 : 0
      const bExact = !b.includeSubdomains && !b.domain.startsWith('.') ? 1 : 0
      if (aExact !== bExact) return bExact - aExact
      return b.domain.length - a.domain.length
    })
  const byName = new Map<string, string>()
  for (const c of matched) {
    if (!byName.has(c.name)) byName.set(c.name, c.value)
  }
  return Array.from(byName.entries())
    .map(([k, v]) => `${k}=${v}`)
    .join('; ')
}

function toPuppeteerCookies(cookies: ParsedCookie[]) {
  return cookies.map((c) => ({
    name: c.name,
    value: c.value,
    domain: c.domain,
    path: c.path,
    secure: c.secure,
    httpOnly: c.httpOnly,
    ...(c.expires > 0 ? { expires: c.expires } : {}),
  }))
}

function parseResolution(raw: unknown): { width: number; height: number; pixels: number } {
  const m = String(raw || '').match(/(\d{2,5})\s*[xX×]\s*(\d{2,5})/)
  if (!m) return { width: 0, height: 0, pixels: 0 }
  const width = Number(m[1])
  const height = Number(m[2])
  if (!Number.isFinite(width) || !Number.isFinite(height) || width <= 0 || height <= 0) {
    return { width: 0, height: 0, pixels: 0 }
  }
  return { width, height, pixels: width * height }
}

function inferQualityFromUrl(url: string, fallback: string): string {
  const file = stripQuery(url).split('/').pop() || ''
  const lower = file.toLowerCase()
  if (lower.includes('_or4') || lower.includes('_origin')) return 'origin'
  if (lower.includes('_uhd60') || lower.includes('_uhdh')) return 'uhd_h'
  if (lower.includes('_uhd')) return 'uhd'
  if (lower.includes('_hd60') || lower.includes('_hdh')) return 'hd_h'
  if (lower.includes('_hd')) return 'hd'
  if (lower.includes('_sd')) return 'sd'
  if (lower.includes('_sld')) return 'sld'
  if (lower.includes('_ld')) return 'ld'
  return fallback
}

function qualityTierScore(quality: string): number {
  const q = quality.toLowerCase()
  if (q === 'origin' || q === 'origion' || q.includes('origin')) return 50_000
  if (q === 'uhd_60' || q === 'uhd_h' || q.includes('full_hd')) return 30_000
  if (q.startsWith('uhd')) return 25_000
  if (q === 'hd_60' || q === 'hd_h') return 20_000
  if (q.startsWith('hd')) return 15_000
  if (q.startsWith('sd')) return 10_000
  if (q === 'ld' || q.startsWith('ld')) return 5_000
  if (q.startsWith('sld')) return 1_000
  return 0
}

export function isIncompatibleFlvCodec(vcodec: string): boolean {
  const c = vcodec.toLowerCase()
  return c.includes('bytevc1') || c.includes('hevc') || c.includes('h265') || c.includes('265')
}

export function rankCandidate(c: Candidate, lock?: QualityLock | null): number {
  if (c.isAudioOnly) return 10
  if (c.kind === 'flv' && isIncompatibleFlvCodec(c.vcodec)) return 50

  let score = c.vcodec && isIncompatibleFlvCodec(c.vcodec) ? 500_000 : 1_000_000
  if (lock) {
    if (c.quality.toLowerCase() === lock.quality.toLowerCase()) {
      score += 400_000
    } else if (c.width > 0 && c.height > 0 && c.width === lock.width && c.height === lock.height) {
      score += 250_000
    }
  }
  if (c.pixels > 0) {
    score += Math.min(c.pixels, 8_500_000) / 100
  }
  score += qualityTierScore(c.quality)
  score += Math.max(0, c.level) * 500
  if (c.vbitrate > 0) {
    score += Math.min(c.vbitrate, 20_000_000) / 10_000
  }
  // Prefer FLV over HLS at the exact same tier/resolution for instant frame-0 start;
  // HLS of the same tier immediately follows before stepping down in resolution.
  if (c.kind === 'flv') score += 50
  return score
}

export function sortCandidates(candidates: Candidate[], lock?: QualityLock | null): Candidate[] {
  const seen = new Set<string>()
  const deduped: Candidate[] = []
  for (const c of candidates) {
    const key = `${c.quality}|${c.kind}|${stripQuery(c.url)}`
    if (seen.has(key)) continue
    seen.add(key)
    deduped.push(c)
  }
  return deduped.sort((a, b) => rankCandidate(b, lock) - rankCandidate(a, lock))
}

export function pickPullUrls(roomData: any): Candidate[] {
  const out: Candidate[] = []
  const su = roomData?.stream_url || roomData
  if (!su || typeof su !== 'object') return out

  const pullData = su?.live_core_sdk_data?.pull_data || su?.streamData?.pull_data || su?.pull_data
  const levelMap = new Map<string, number>()
  const qualities = Array.isArray(pullData?.options?.qualities) ? pullData.options.qualities : []
  for (const q of qualities) {
    if (typeof q?.sdk_key === 'string' && typeof q?.level === 'number') {
      levelMap.set(q.sdk_key, q.level)
    }
  }

  let sd: any = pullData?.stream_data
  if (typeof sd === 'string') {
    try {
      sd = JSON.parse(sd)
    } catch {
      sd = null
    }
  }
  if (sd?.data && typeof sd.data === 'object') {
    for (const [quality, q] of Object.entries<any>(sd.data)) {
      const main = q?.main
      if (!main || typeof main !== 'object') continue
      let sp: Record<string, any> = {}
      if (typeof main.sdk_params === 'string') {
        try {
          sp = JSON.parse(main.sdk_params)
        } catch {}
      } else if (main.sdk_params && typeof main.sdk_params === 'object') {
        sp = main.sdk_params
      }
      const { width, height, pixels } = parseResolution(sp.resolution)
      const vbitrate = Number(sp.vbitrate || 0) || 0
      const vcodec = String(sp.VCodec || sp.vcodec || '').toLowerCase()
      const level = levelMap.get(quality) ?? 0
      const keyAo = quality.toLowerCase() === 'ao'
      if (typeof main.flv === 'string' && main.flv.trim()) {
        const url = main.flv.trim()
        out.push({
          quality,
          kind: 'flv',
          url,
          width,
          height,
          pixels,
          vbitrate,
          vcodec,
          level,
          isAudioOnly: keyAo || url.includes('only_audio=1'),
        })
      }
      if (typeof main.hls === 'string' && main.hls.includes('.m3u8')) {
        const url = main.hls.trim()
        out.push({
          quality,
          kind: 'hls',
          url,
          width,
          height,
          pixels,
          vbitrate,
          vcodec,
          level,
          isAudioOnly: keyAo || url.includes('only_audio=1'),
        })
      }
    }
  }

  // Fallback flat maps (only useful if live_core_sdk_data had no matching entries).
  if (out.length === 0) {
    const flvMap = su?.flv_pull_url
    if (flvMap && typeof flvMap === 'object') {
      for (const [k, v] of Object.entries<any>(flvMap)) {
        if (typeof v !== 'string' || !v.trim()) continue
        const quality = inferQualityFromUrl(v, k.toLowerCase())
        out.push({
          quality,
          kind: 'flv',
          url: v.trim(),
          width: 0,
          height: 0,
          pixels: 0,
          vbitrate: 0,
          vcodec: '',
          level: 0,
          isAudioOnly: v.includes('only_audio=1'),
        })
      }
    }
    if (typeof su?.hls_pull_url === 'string' && su.hls_pull_url.includes('.m3u8')) {
      const url = su.hls_pull_url.trim()
      out.push({
        quality: inferQualityFromUrl(url, 'hd'),
        kind: 'hls',
        url,
        width: 0,
        height: 0,
        pixels: 0,
        vbitrate: 0,
        vcodec: '',
        level: 0,
        isAudioOnly: false,
      })
    }
    if (typeof su?.rtmp_pull_url === 'string' && su.rtmp_pull_url.trim()) {
      const url = su.rtmp_pull_url.trim()
      out.push({
        quality: inferQualityFromUrl(url, 'origin'),
        kind: 'flv',
        url,
        width: 0,
        height: 0,
        pixels: 0,
        vbitrate: 0,
        vcodec: '',
        level: 0,
        isAudioOnly: url.includes('only_audio=1'),
      })
    }
  }
  return out
}

export function resolveSingleVariantM3u8(playlistUrl: string, playlistBody: string): string {
  if (!playlistBody.includes('#EXT-X-STREAM-INF')) return playlistUrl
  const lines = playlistBody.split(/\r?\n/)
  let bestUrl: string | null = null
  let bestScore = -1
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim()
    if (!line.startsWith('#EXT-X-STREAM-INF:')) continue
    let nextUri = ''
    for (let j = i + 1; j < lines.length; j++) {
      const cand = lines[j].trim()
      if (!cand) continue
      if (cand.startsWith('#')) continue
      nextUri = cand
      break
    }
    if (!nextUri) continue
    const resMatch = line.match(/RESOLUTION=(\d+)x(\d+)/i)
    const bwMatch = line.match(/BANDWIDTH=(\d+)/i)
    const codecMatch = line.match(/CODECS="([^"]+)"/i)
    const pixels = resMatch ? Number(resMatch[1]) * Number(resMatch[2]) : 0
    const bw = bwMatch ? Number(bwMatch[1]) : 0
    const codecs = (codecMatch?.[1] || '').toLowerCase()
    const isH264 = codecs.includes('avc1') || codecs === ''
    const score = (isH264 ? 1_000_000_000 : 0) + pixels * 100 + bw / 1000
    if (score > bestScore) {
      bestScore = score
      try {
        bestUrl = new URL(nextUri, playlistUrl).href
      } catch {
        bestUrl = nextUri
      }
    }
  }
  return bestUrl || playlistUrl
}

export function parseKeyframeResolutions(csvOutput: string): {
  counts: Record<string, number>
  stable: boolean
  dominant: string | null
} {
  const counts: Record<string, number> = {}
  for (const line of csvOutput.split(/\r?\n/)) {
    const parts = line.trim().split(',')
    if (parts.length < 2) continue
    const w = Number(parts[0])
    const h = Number(parts[1])
    if (!Number.isFinite(w) || !Number.isFinite(h) || w <= 0 || h <= 0) continue
    const key = `${w}x${h}`
    counts[key] = (counts[key] || 0) + 1
  }
  const keys = Object.keys(counts)
  let dominant: string | null = null
  let dominantCount = -1
  for (const k of keys) {
    if (counts[k] > dominantCount) {
      dominantCount = counts[k]
      dominant = k
    }
  }
  return { counts, stable: keys.length <= 1, dominant }
}

// ---------------------------------------------------------------- runtime ---

function arg(name: string, dflt?: string) {
  const i = process.argv.indexOf(name)
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : dflt
}

const ffmpegMonitor = `
import ctypes, os, signal, subprocess, sys
child = None
def stop(sig, frame):
    if child and child.poll() is None:
        child.send_signal(signal.SIGINT)
signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)
parent = os.getppid()
ctypes.CDLL(None).prctl(1, signal.SIGTERM)
if os.getppid() != parent:
    sys.exit(143)
child = subprocess.Popen(sys.argv[1:])
try:
    sys.exit(child.wait())
except BaseException:
    if child.poll() is None:
        child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
    raise
`

const cleanupMonitor = `
import ctypes, json, os, pathlib, shutil, signal, sys, time
owner = int(sys.argv[1])
lock = pathlib.Path(sys.argv[2])
prefix = sys.argv[3]
def cleanup(sig=None, frame=None):
    targets = []
    for proc in pathlib.Path('/proc').glob('[0-9]*'):
        try:
            comm = (proc / 'comm').read_text().strip()
            cmd = (proc / 'cmdline').read_bytes().replace(b'\\0', b' ').decode(errors='replace')
        except Exception:
            continue
        if comm in {'chrome', 'google-chrome'} and prefix in cmd:
            targets.append(int(proc.name))
    for pid in targets:
        try: os.kill(pid, signal.SIGTERM)
        except ProcessLookupError: pass
    time.sleep(2)
    for pid in targets:
        if pathlib.Path(f'/proc/{pid}').exists():
            try: os.kill(pid, signal.SIGKILL)
            except ProcessLookupError: pass
    for profile in pathlib.Path('/tmp').glob(prefix + '*'):
        shutil.rmtree(profile, ignore_errors=True)
    try:
        if json.loads(lock.read_text()).get('pid') == owner:
            lock.unlink(missing_ok=True)
    except Exception:
        pass
    sys.exit(0)
signal.signal(signal.SIGTERM, cleanup)
parent = os.getppid()
ctypes.CDLL(None).prctl(1, signal.SIGTERM)
if os.getppid() != parent:
    cleanup()
while os.getppid() == parent:
    time.sleep(1)
cleanup()
`

if (import.meta.main) {
  const handle = (process.argv[2] || 'mao_asaoka').replace(/^@/, '')
  const untilHHMM = arg('--until')
  const maxMinutes = Number(arg('--max-minutes', '240'))
  const pollSeconds = Number(arg('--poll', '15'))
  const once = process.argv.includes('--once')
  const archiveRoot = arg('--archive-root', '/app/archive/tiktok-live')!
  const cookiePath = arg('--cookie', '/app/assets/cookies/tcookies.txt')!
  const ffmpegBin = arg('--ffmpeg', '/usr/bin/ffmpeg')!
  const ffprobeBin = arg('--ffprobe', '/usr/bin/ffprobe')!
  const firstByteTimeoutMs = Number(arg('--first-byte-timeout', '30')) * 1000
  const minValidDuration = Number(arg('--min-valid-duration', '2'))

  const deadlineMs = (() => {
    const byMax = Date.now() + maxMinutes * 60_000
    if (!untilHHMM) return byMax
    const [h, m] = untilHHMM.split(':').map(Number)
    const d = new Date()
    const jstNow = new Date(d.toLocaleString('en-US', { timeZone: 'Asia/Tokyo' }))
    const target = new Date(jstNow)
    target.setHours(h, m, 0, 0)
    if (target <= jstNow) target.setDate(target.getDate() + 1)
    const untilMs = Date.now() + (target.getTime() - jstNow.getTime())
    return Math.min(byMax, untilMs)
  })()

  function log(msg: string) {
    process.stdout.write(`[tt-watch ${new Date().toISOString()}] ${msg}\n`)
  }

  let cachedCookies: ParsedCookie[] = []
  let cachedCookieStamp = ''
  let browserCookiesDirty = false
  let lastLoginCheckAt = 0

  function loadFreshCookies(): ParsedCookie[] {
    let stamp = 'missing'
    try {
      if (fs.existsSync(cookiePath)) {
        const st = fs.statSync(cookiePath)
        stamp = `${st.mtimeMs}:${st.size}`
      }
    } catch {}
    if (stamp !== cachedCookieStamp) {
      cachedCookies = parseCookies(cookiePath)
      const prevStamp = cachedCookieStamp
      cachedCookieStamp = stamp
      browserCookiesDirty = true
      const hasSession = cachedCookies.some((c) => c.name === 'sessionid')
      if (prevStamp) {
        log(`reloaded cookie jar (${cachedCookies.length} valid cookies, sessionid=${hasSession})`)
      } else {
        log(`loaded cookie jar (${cachedCookies.length} valid cookies, sessionid=${hasSession})`)
      }
    }
    return cachedCookies
  }

  function curlGet(url: string, host: string, extraHeaders: string[] = [], timeoutSec = 15): { code: number; body: string } {
    const cookies = loadFreshCookies()
    const cookieHeader = buildCookieHeaderForHost(cookies, host)
    const args = [
      '-sS',
      '-L',
      '--max-time',
      String(timeoutSec),
      '-w',
      '\n__HTTP_CODE__:%{http_code}',
      '-H',
      `User-Agent: ${REQUEST_UA}`,
      '-H',
      'Accept-Language: ja-JP,ja;q=0.9,en-US;q=0.8,en;q=0.7',
    ]
    if (cookieHeader) args.push('-H', `Cookie: ${cookieHeader}`)
    for (const h of extraHeaders) args.push('-H', h)
    args.push(url)
    const res = spawnSync('curl', args, { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024, timeout: (timeoutSec + 5) * 1000 })
    const raw = res.stdout || ''
    const marker = '\n__HTTP_CODE__:'
    const idx = raw.lastIndexOf(marker)
    if (idx < 0) return { code: 0, body: raw }
    return { code: Number(raw.slice(idx + marker.length).trim()) || 0, body: raw.slice(0, idx) }
  }

  function verifyLogin(force = false) {
    const now = Date.now()
    if (!force && now - lastLoginCheckAt < 30 * 60_000) return
    lastLoginCheckAt = now
    const cookies = loadFreshCookies()
    const hasSession = cookies.some((c) => c.name === 'sessionid')
    if (!hasSession) {
      log('WARN login health: sessionid missing from cookie jar; continuing with degraded/guest cookies')
      return
    }
    const r = curlGet('https://www.tiktok.com/passport/web/account/info/?aid=1988', 'www.tiktok.com', [
      'Referer: https://www.tiktok.com/',
    ])
    try {
      const j = JSON.parse(r.body)
      const uid = String(j?.data?.user_id_str || j?.data?.user_id || '')
      const username = String(j?.data?.username || '')
      if (r.code === 200 && uid && uid !== '0') {
        log(`login verified user=@${username || '?'} uid=${uid.slice(0, 6)}... (http=200)`)
        return
      }
      log(`WARN login check non-authenticated http=${r.code} msg=${j?.message || ''} err=${j?.data?.error_code ?? ''}`)
    } catch {
      log(`WARN login check unreadable http=${r.code} len=${r.body.length}`)
    }
  }

  const lockPath = path.join(archiveRoot, `watch-${handle}.lock`)
  let lockHeld = false
  function acquireLock(): boolean {
    fs.mkdirSync(archiveRoot, { recursive: true })
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        const fd = fs.openSync(lockPath, 'wx')
        fs.writeSync(fd, JSON.stringify({ pid: process.pid, handle, startedAt: new Date().toISOString() }))
        fs.closeSync(fd)
        lockHeld = true
        return true
      } catch (e: any) {
        if (e?.code !== 'EEXIST') throw e
        let stale = true
        try {
          const prev = JSON.parse(fs.readFileSync(lockPath, 'utf8'))
          if (prev?.pid) {
            try {
              process.kill(prev.pid, 0)
              stale = false
            } catch {
              stale = true
            }
          }
        } catch {
          stale = true
        }
        if (!stale) return false
        log(`removing stale lock ${lockPath}`)
        try {
          fs.rmSync(lockPath)
        } catch {}
      }
    }
    return false
  }
  function releaseLock() {
    if (!lockHeld) return
    try {
      const prev = JSON.parse(fs.readFileSync(lockPath, 'utf8'))
      if (prev?.pid === process.pid) fs.rmSync(lockPath)
    } catch {}
    lockHeld = false
  }

  let stopping = false
  let activeChild: ReturnType<typeof spawn> | null = null
  let cleanupChild: ReturnType<typeof spawn> | null = null
  const profilePrefix = `tt-watch-${handle}-${process.pid}-`
  const persistentProfileDir = `/tmp/${profilePrefix}profile`
  let persistentBrowser: Awaited<ReturnType<typeof puppeteer.launch>> | null = null
  let persistentPage: any = null

  function startCleanupMonitor() {
    cleanupChild = spawn('/usr/bin/python3', ['-c', cleanupMonitor, String(process.pid), lockPath, profilePrefix], {
      stdio: 'ignore',
    })
  }

  function onSignal(sig: NodeJS.Signals) {
    if (stopping) return
    stopping = true
    log(`received ${sig}; finalizing current capture then exiting`)
    if (activeChild && !activeChild.killed) {
      try {
        activeChild.kill('SIGINT')
      } catch {}
    }
  }
  process.on('SIGINT', () => onSignal('SIGINT'))
  process.on('SIGTERM', () => onSignal('SIGTERM'))
  process.on('exit', () => {
    try {
      fs.rmSync(persistentProfileDir, { recursive: true, force: true })
    } catch {}
    releaseLock()
    if (cleanupChild && !cleanupChild.killed) {
      try {
        cleanupChild.kill('SIGTERM')
      } catch {}
    }
    if (persistentBrowser) {
      try {
        persistentBrowser.close()
      } catch {}
    }
  })

  type SessionState = { roomId: string; dir: string; part: number; lock: QualityLock | null; manifest: any }
  let session: SessionState | null = null

  function fetchWebcastRoomInfo(roomId: string): { status: number | null; title?: string; candidates: Candidate[] } | null {
    // Primary: App-host room/info returns the full quality ladder (origin/uhd_h/uhd_60/hd_h/hd/sd/ld/ao).
    const r = curlGet(
      `https://webcast.tiktokv.com/webcast/room/info/?aid=1233&room_id=${encodeURIComponent(roomId)}`,
      'webcast.tiktokv.com',
      ['Referer: https://www.tiktok.com/'],
      15,
    )
    try {
      const parsed = JSON.parse(r.body)
      const data = parsed?.data
      if (data && typeof data === 'object') {
        const status = typeof data.status === 'number' ? data.status : null
        const title = typeof data.title === 'string' ? data.title : undefined
        const candidates = status === 2 ? pickPullUrls(data) : []
        return { status, title, candidates }
      }
    } catch {}

    // Fallback: web-host room/info
    const rw = curlGet(
      `https://webcast.tiktok.com/webcast/room/info/?aid=1988&app_language=ja&room_id=${encodeURIComponent(roomId)}`,
      'webcast.tiktok.com',
      [`Referer: https://www.tiktok.com/@${handle}/live`],
      15,
    )
    try {
      const parsed = JSON.parse(rw.body)
      const data = parsed?.data
      if (data && typeof data === 'object') {
        const status = typeof data.status === 'number' ? data.status : null
        const title = typeof data.title === 'string' ? data.title : undefined
        const candidates = status === 2 ? pickPullUrls(data) : []
        return { status, title, candidates }
      }
    } catch {}
    return null
  }

  function probeLiveApi(): Probe | null {
    const r = curlGet(
      `https://www.tiktok.com/api-live/user/room/?aid=1988&sourceType=54&uniqueId=${encodeURIComponent(handle)}`,
      'www.tiktok.com',
      ['Referer: https://www.tiktok.com/'],
      15,
    )
    if (r.code !== 200 || !r.body) return null
    let payload: any
    try {
      payload = JSON.parse(r.body)
    } catch {
      return null
    }
    const user = payload?.data?.user
    const liveRoom = payload?.data?.liveRoom
    if (!user) return null
    const roomId = user?.roomId ? String(user.roomId) : liveRoom?.roomId ? String(liveRoom.roomId) : null
    const userStatus = typeof user?.status === 'number' ? user.status : null
    const roomStatus = typeof liveRoom?.status === 'number' ? liveRoom.status : null
    const effectiveStatus = roomStatus ?? userStatus
    const title = typeof liveRoom?.title === 'string' ? liveRoom.title : undefined

    if (!roomId || effectiveStatus !== 2 || userStatus !== 2) {
      return { handle, roomId, status: effectiveStatus, title, candidates: [], source: 'api-live' }
    }

    // Room is live: fetch full quality ladder from webcast.tiktokv.com and merge with api-live fallback.
    const apiCandidates = pickPullUrls({ streamData: liveRoom?.streamData })
    const webcast = fetchWebcastRoomInfo(roomId)
    if (webcast && webcast.status !== null && webcast.status !== 2) {
      return { handle, roomId, status: webcast.status, title: webcast.title || title, candidates: [], source: 'tiktokv' }
    }
    const merged = sortCandidates([...(webcast?.candidates || []), ...apiCandidates], session?.lock)
    return {
      handle,
      roomId,
      status: 2,
      title: webcast?.title || title,
      candidates: merged,
      source: webcast?.candidates?.length ? 'api-live+tiktokv' : 'api-live',
    }
  }

  async function ensurePersistentBrowser() {
    if (persistentBrowser && persistentBrowser.isConnected()) {
      if (browserCookiesDirty && persistentPage) {
        const cks = toPuppeteerCookies(loadFreshCookies())
        if (cks.length) await persistentPage.setCookie(...cks).catch(() => {})
        browserCookiesDirty = false
      }
      return persistentBrowser
    }
    if (persistentBrowser) {
      await persistentBrowser.close().catch(() => {})
      persistentBrowser = null
      persistentPage = null
    }
    const xvfbDisplay =
      process.env.DISPLAY ||
      (fs.existsSync('/tmp/.X11-unix/X98') ? ':98' : fs.existsSync('/tmp/.X11-unix/X99') ? ':99' : '')
    const useHeaded = Boolean(xvfbDisplay)
    persistentBrowser = await puppeteer.launch({
      executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || '/usr/bin/google-chrome-stable',
      headless: useHeaded ? false : ('new' as any),
      userDataDir: persistentProfileDir,
      env: useHeaded ? { ...process.env, DISPLAY: xvfbDisplay } : process.env,
      args: [
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--disable-blink-features=AutomationControlled',
        '--ignore-gpu-blocklist',
        '--disable-features=Vulkan',
        '--window-size=1600,1200',
      ],
    })
    persistentPage = await persistentBrowser.newPage()
    await persistentPage.setUserAgent(REQUEST_UA)
    await persistentPage.setExtraHTTPHeaders({ 'accept-language': 'ja-JP,ja;q=0.9,en-US;q=0.8,en;q=0.7' })
    await persistentPage.evaluateOnNewDocument(() => {
      Object.defineProperty(navigator, 'webdriver', { get: () => false })
    })
    const cookies = toPuppeteerCookies(loadFreshCookies())
    if (cookies.length) await persistentPage.setCookie(...cookies)
    browserCookiesDirty = false
    return persistentBrowser
  }

  async function persistentBrowserProbe(): Promise<Probe> {
    try {
      await ensurePersistentBrowser()
      await persistentPage
        .goto(`https://www.tiktok.com/@${handle}/live`, { waitUntil: 'domcontentloaded', timeout: 45000 })
        .catch(() => {})
      await new Promise((r) => setTimeout(r, 2500))
      const room = await persistentPage
        .evaluate(() => {
          const s = (window as any).SIGI_STATE
          const liveRoom = s?.LiveRoom?.liveRoomUserInfo?.liveRoom
          const user = s?.LiveRoom?.liveRoomUserInfo?.user
          const roomId = user?.roomId || liveRoom?.roomId || null
          const status = liveRoom?.status ?? user?.status ?? null
          const title = typeof liveRoom?.title === 'string' ? liveRoom.title : undefined
          const streamData = liveRoom?.streamData || null
          return { roomId, status, title, streamData }
        })
        .catch(() => null)
      const roomId = room?.roomId ? String(room.roomId) : null
      if (!roomId) {
        log('browser fallback: no roomId found (user not live / not found)')
        return { handle, roomId: null, status: null, candidates: [], source: 'browser' }
      }
      if (room.status !== null && Number(room.status) !== 2) {
        return { handle, roomId, status: Number(room.status), title: room.title, candidates: [], source: 'browser' }
      }
      const webcast = fetchWebcastRoomInfo(roomId)
      const sigiCandidates = pickPullUrls({ streamData: room.streamData })
      let webApiCandidates: Candidate[] = []
      let status = webcast?.status ?? (room.status !== null ? Number(room.status) : null)
      if (!webcast || webcast.candidates.length === 0) {
        const api = await persistentPage
          .evaluate(async (rid: string) => {
            const url = `https://webcast.tiktok.com/webcast/room/info/?aid=1988&app_language=ja&room_id=${rid}`
            const r = await fetch(url, { credentials: 'include' })
            return { status: r.status, text: await r.text() }
          }, roomId)
          .catch((e: any) => ({ status: 0, text: String(e) }))
        try {
          const roomData = JSON.parse(api.text)?.data
          if (typeof roomData?.status === 'number') status = roomData.status
          if (status === 2) webApiCandidates = pickPullUrls(roomData)
        } catch {}
      }
      log(`browser probe roomId=${roomId} room.status=${status} (2=living,4=ended)`)
      if (status !== 2) return { handle, roomId, status, title: room.title, candidates: [], source: 'browser' }
      const candidates = sortCandidates(
        [...(webcast?.candidates || []), ...webApiCandidates, ...sigiCandidates],
        session?.lock,
      )
      return { handle, roomId, status, title: webcast?.title || room.title, candidates, source: 'browser+tiktokv' }
    } catch (e) {
      log(`persistent probe error: ${e instanceof Error ? e.message : String(e)}`)
      await persistentBrowser?.close().catch(() => {})
      persistentBrowser = null
      persistentPage = null
      return { handle, roomId: null, status: null, candidates: [], source: 'browser-error' }
    }
  }

  function buildFfmpegHeaders(targetUrl: string): string {
    let host = 'www.tiktok.com'
    try {
      host = new URL(targetUrl).hostname
    } catch {}
    const cookieHeader = buildCookieHeaderForHost(loadFreshCookies(), host)
    const lines = [
      `User-Agent: ${REQUEST_UA}`,
      `Referer: https://www.tiktok.com/@${handle}/live`,
      'Origin: https://www.tiktok.com',
    ]
    if (cookieHeader) lines.push(`Cookie: ${cookieHeader}`)
    return lines.join('\r\n') + '\r\n'
  }

  function probeMedia(file: string): Record<string, any> {
    try {
      const res = spawnSync(
        ffprobeBin,
        [
          '-v',
          'error',
          '-show_entries',
          'format=duration,size,bit_rate:stream=index,codec_name,codec_type,width,height,r_frame_rate,avg_frame_rate,sample_rate,channels',
          '-of',
          'json',
          file,
        ],
        { encoding: 'utf8' },
      )
      if (res.status === 0 && res.stdout) return JSON.parse(res.stdout)
    } catch {}
    return {}
  }

  function scanKeyframeResolutions(file: string) {
    try {
      const res = spawnSync(
        ffprobeBin,
        [
          '-v',
          'error',
          '-skip_frame',
          'nokey',
          '-select_streams',
          'v:0',
          '-show_entries',
          'frame=width,height',
          '-of',
          'csv=p=0',
          file,
        ],
        { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024, timeout: 120_000 },
      )
      if (res.status === 0 && res.stdout) return parseKeyframeResolutions(res.stdout)
    } catch {}
    return { counts: {}, stable: true, dominant: null }
  }

  function resolveCaptureUrl(cand: Candidate): string {
    if (cand.kind !== 'hls') return cand.url
    let host = 'www.tiktok.com'
    try {
      host = new URL(cand.url).hostname
    } catch {}
    const res = curlGet(cand.url, host, [`Referer: https://www.tiktok.com/@${handle}/live`], 10)
    if (res.code === 200 && res.body.includes('#EXT-X-STREAM-INF')) {
      const resolved = resolveSingleVariantM3u8(cand.url, res.body)
      if (resolved !== cand.url) {
        log(`locked HLS master playlist -> single variant ${stripQuery(resolved)}`)
      }
      return resolved
    }
    return cand.url
  }

  function captureCandidate(
    cand: Candidate,
    mediaPath: string,
    ffLog: string,
    capSeconds: number,
  ): Promise<{ ok: boolean; bytes: number }> {
    const captureUrl = resolveCaptureUrl(cand)
    const headers = buildFfmpegHeaders(captureUrl)
    return new Promise((resolve) => {
      const fd = fs.openSync(ffLog, 'a')
      const ffmpegArgs = [
        ffmpegBin,
        '-y',
        '-rw_timeout',
        '30000000',
        '-headers',
        headers,
        '-i',
        captureUrl,
        ...(cand.isAudioOnly ? ['-vn'] : []),
        '-sn',
        '-dn',
        '-t',
        String(capSeconds),
        '-c',
        'copy',
        mediaPath,
      ]
      const child = spawn('/usr/bin/python3', ['-c', ffmpegMonitor, ...ffmpegArgs], { stdio: ['ignore', fd, fd] })
      activeChild = child
      let settled = false
      let forceTimer: ReturnType<typeof setTimeout> | null = null
      const finish = (ok: boolean) => {
        if (settled) return
        settled = true
        clearTimeout(watchdog)
        clearTimeout(wallTimer)
        if (forceTimer) clearTimeout(forceTimer)
        try {
          fs.closeSync(fd)
        } catch {}
        if (activeChild === child) activeChild = null
        const bytes = fs.existsSync(mediaPath) ? fs.statSync(mediaPath).size : 0
        resolve({ ok: ok && bytes > 0, bytes })
      }
      const watchdog = setTimeout(() => {
        const bytes = fs.existsSync(mediaPath) ? fs.statSync(mediaPath).size : 0
        if (bytes === 0 && !stopping) {
          log(`no bytes within ${firstByteTimeoutMs / 1000}s on quality=${cand.quality} kind=${cand.kind}; dropping`)
          try {
            child.kill('SIGKILL')
          } catch {}
        }
      }, firstByteTimeoutMs)
      const wallTimer = setTimeout(() => {
        log(`capture wall-clock limit reached after ${capSeconds}s; finalizing`)
        try {
          child.kill('SIGINT')
        } catch {}
        forceTimer = setTimeout(() => {
          try {
            child.kill('SIGKILL')
          } catch {}
        }, 10_000)
      }, capSeconds * 1000)
      child.on('close', () => finish(true))
      child.on('error', () => finish(false))
    })
  }

  function openSession(roomId: string, title?: string): SessionState {
    const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19)
    const dir = path.join(archiveRoot, `${handle}-${stamp}`)
    fs.mkdirSync(dir, { recursive: true })
    const manifest = { handle, roomId, title: title || null, startedAt: new Date().toISOString(), lockedQuality: null as QualityLock | null, parts: [] as any[] }
    return { roomId, dir, part: 0, lock: null, manifest }
  }

  function writeManifest(s: SessionState) {
    s.manifest.lockedQuality = s.lock
    try {
      fs.writeFileSync(path.join(s.dir, 'manifest.json'), JSON.stringify(s.manifest, null, 2))
    } catch {}
  }

  function isDegradedCandidate(cand: Candidate, allCands: Candidate[], lock: QualityLock | null): boolean {
    if (cand.isAudioOnly) return true
    const q = cand.quality.toLowerCase()
    if (q.startsWith('sld') || q === 'ld' || q.startsWith('ld') || q.startsWith('sd')) return true
    if (lock && cand.pixels > 0 && cand.pixels < lock.pixels) return true
    const topPixels = Math.max(0, ...allCands.filter((c) => !c.isAudioOnly).map((c) => c.pixels))
    if (topPixels > 0 && cand.pixels > 0 && cand.pixels < topPixels) return true
    return false
  }

  async function captureSegment(probe: Extract<Probe, { candidates: Candidate[] }>): Promise<boolean> {
    if (!probe.roomId || probe.status !== 2 || !probe.candidates.length) return false
    if (!session || session.roomId !== probe.roomId) {
      if (session) writeManifest(session)
      session = openSession(probe.roomId, probe.title)
      log(`new session room=${probe.roomId} dir=${session.dir} source=${probe.source}`)
    }
    session.part += 1
    const partName = `part${String(session.part).padStart(2, '0')}`
    const mediaPath = path.join(session.dir, `${partName}.mkv`)
    const ffLog = path.join(session.dir, `${partName}.ffmpeg.log`)

    let cands = sortCandidates(probe.candidates, session.lock)
    const ladderSummary = cands
      .slice(0, 5)
      .map((c) => `${c.quality}/${c.kind}(${c.width && c.height ? `${c.width}x${c.height}` : '?'},${c.vcodec || '?'})`)
      .join(', ')
    log(`candidate ladder: ${ladderSummary}`)

    const maxAttempts = Math.min(cands.length + 2, 12)
    for (let attempt = 0, idx = 0; attempt < maxAttempts && idx < cands.length; attempt++, idx++) {
      if (stopping || Date.now() >= deadlineMs) break
      const cand = cands[idx]
      const capSeconds = Math.max(1, Math.floor((deadlineMs - Date.now()) / 1000))
      const resLabel = cand.width && cand.height ? `${cand.width}x${cand.height}` : '?'
      log(
        `capturing ${partName} attempt=${attempt + 1} quality=${cand.quality} kind=${cand.kind} res=${resLabel} codec=${cand.vcodec || '?'} url=${stripQuery(cand.url)} -> ${mediaPath}`,
      )
      const startedAt = new Date().toISOString()

      // While stuck on audio-only or a degraded lower-resolution tier, keep checking
      // for the locked/higher video tier so we step back up promptly without losing audio.
      let upgradeTimer: ReturnType<typeof setInterval> | null = null
      const degraded = isDegradedCandidate(cand, cands, session.lock)
      if (degraded) {
        const curScore = rankCandidate(cand, session.lock)
        upgradeTimer = setInterval(async () => {
          try {
            const fresh = probeLiveApi()
            if (fresh && fresh.status === 2 && fresh.roomId === session?.roomId) {
              const best = sortCandidates(fresh.candidates, session?.lock)[0]
              if (best && !best.isAudioOnly && rankCandidate(best, session?.lock) > curScore + 4_000) {
                log(
                  `higher tier available during ${cand.quality} capture (${best.quality}/${best.kind} ${best.width}x${best.height}); finalizing ${partName} and upgrading`,
                )
                if (activeChild && !activeChild.killed) {
                  try {
                    activeChild.kill('SIGINT')
                  } catch {}
                }
              }
            }
          } catch {}
        }, 15_000)
      }

      const { ok, bytes } = await captureCandidate(cand, mediaPath, ffLog, capSeconds)
      if (upgradeTimer) {
        clearInterval(upgradeTimer)
        upgradeTimer = null
      }
      const media = ok ? probeMedia(mediaPath) : {}
      const v = (media.streams || []).find((s: any) => s.codec_type === 'video')
      const a = (media.streams || []).find((s: any) => s.codec_type === 'audio')
      const duration = Number(media?.format?.duration || 0)

      if (ok && (v || a) && duration >= minValidDuration) {
        const geom = v ? scanKeyframeResolutions(mediaPath) : { counts: {}, stable: true, dominant: null }
        if (v && v.width > 0 && v.height > 0) {
          const pixels = Number(v.width) * Number(v.height)
          if (!session.lock || pixels > session.lock.pixels) {
            session.lock = { quality: cand.quality, width: Number(v.width), height: Number(v.height), pixels }
          }
        }
        session.manifest.parts.push({
          part: partName,
          file: `${partName}.mkv`,
          quality: cand.quality,
          kind: cand.kind,
          bytes,
          duration: media?.format?.duration ?? null,
          video: v
            ? {
                codec: v.codec_name,
                width: v.width,
                height: v.height,
                fps: v.avg_frame_rate || v.r_frame_rate,
                resolutions: geom.counts,
                resolutionStable: geom.stable,
              }
            : null,
          audio: a ? { codec: a.codec_name, sampleRate: a.sample_rate, channels: a.channels } : null,
          startedAt,
          endedAt: new Date().toISOString(),
        })
        writeManifest(session)
        log(
          `${partName} ok quality=${cand.quality} kind=${cand.kind} bytes=${bytes} dur=${duration}s res=${v ? `${v.width}x${v.height}` : 'audio-only'} stable=${geom.stable}${geom.stable ? '' : ` counts=${JSON.stringify(geom.counts)}`}`,
        )
        return true
      }

      log(`candidate failed (quality=${cand.quality} kind=${cand.kind} bytes=${bytes} dur=${duration}s video=${Boolean(v)}); advancing`)
      try {
        if (fs.existsSync(mediaPath)) fs.rmSync(mediaPath)
      } catch {}
      if (stopping || Date.now() >= deadlineMs) break

      const fresh = probeLiveApi() || (await persistentBrowserProbe())
      if (!fresh.roomId || fresh.status !== 2 || fresh.candidates.length === 0) {
        log('room no longer live during fallback')
        return false
      }
      if (fresh.roomId !== session.roomId) {
        log('room changed during fallback; deferring to outer loop')
        return false
      }
      cands = sortCandidates(fresh.candidates, session.lock)
      if (idx + 1 >= cands.length) {
        log('exhausted candidate ladder')
        return false
      }
    }
    return false
  }

  function nextProbeDelayMs() {
    const base = Math.max(1, pollSeconds) * 1000
    return base + Math.floor(Math.random() * Math.min(base, 8_000))
  }

  ;(async () => {
    if (!acquireLock()) {
      log(`another watcher holds ${lockPath}; exiting`)
      process.exit(0)
    }
    startCleanupMonitor()
    log(
      `watch start handle=${handle} until=${untilHHMM || '(max-minutes)'} deadline=${new Date(deadlineMs).toISOString()} poll=${pollSeconds}s once=${once}`,
    )
    verifyLogin(true)

    let endedStreak = 0
    let firstEndedAt = 0
    while (Date.now() < deadlineMs && !stopping) {
      verifyLogin(false)
      let probe = probeLiveApi()
      if (!probe || (probe.status === 2 && probe.candidates.length === 0)) {
        probe = await persistentBrowserProbe()
      }
      if (probe.status === 2 && probe.roomId && probe.candidates.length) {
        endedStreak = 0
        firstEndedAt = 0
        const wrote = await captureSegment(probe as any)
        if (wrote) {
          log('segment ended; reconnect recheck in 10s')
          await new Promise((r) => setTimeout(r, 10_000))
          continue
        }
      } else if (session && probe.status === 4) {
        endedStreak += 1
        if (!firstEndedAt) firstEndedAt = Date.now()
        log(`ended confirmation ${endedStreak}/3; elapsed=${Math.floor((Date.now() - firstEndedAt) / 1000)}s/60s`)
      } else {
        endedStreak = 0
        firstEndedAt = 0
      }

      const activeSession = session as SessionState | null
      if (activeSession && endedStreak >= 3 && Date.now() - firstEndedAt >= 60_000) {
        writeManifest(activeSession)
        log(`session finalized room=${activeSession.roomId} parts=${activeSession.manifest.parts.length}`)
        session = null
        if (once) {
          log('once mode: session done, exiting')
          break
        }
      }
      if (once && !session) {
        log('once mode: not live now, exiting')
        break
      }
      if (stopping) break
      await new Promise((r) => setTimeout(r, nextProbeDelayMs()))
    }
    if (session) writeManifest(session)
    log(`watch end (${stopping ? 'stopped' : 'deadline reached or once'})`)
    process.exit(0)
  })()
}
