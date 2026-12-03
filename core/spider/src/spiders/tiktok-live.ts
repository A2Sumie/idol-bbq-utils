import { HTTPClient, UserAgent } from '../utils'

const TIKTOK_LIVE_HTTP_TIMEOUT_MS = 15000

export interface TikTokLiveCandidate {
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

export interface TikTokLiveProbeResult {
    live: boolean
    roomId?: string
    m3u8?: string
    flv?: string
    quality?: string
    resolution?: string
    title?: string
    candidates?: Array<TikTokLiveCandidate>
    reason?: string
}

const SIGI_STATE_RE = /<script\s+id="SIGI_STATE"[^>]*>([\s\S]*?)<\/script>/

function extractSigiState(html: string): string | null {
    return html.match(SIGI_STATE_RE)?.[1] || null
}

interface LiveQuality {
    sdk_key?: string
    level?: number
    name?: string
}

function parseResolution(raw: unknown): { width: number; height: number; pixels: number } {
    const match = String(raw || '').match(/(\d{2,5})\s*[xX×]\s*(\d{2,5})/)
    if (!match) return { width: 0, height: 0, pixels: 0 }
    const width = Number(match[1])
    const height = Number(match[2])
    if (!Number.isFinite(width) || !Number.isFinite(height) || width <= 0 || height <= 0) {
        return { width: 0, height: 0, pixels: 0 }
    }
    return { width, height, pixels: width * height }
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

export function rankLiveCandidate(
    c: TikTokLiveCandidate,
    options: { preferKind?: 'flv' | 'hls'; lockQuality?: string; lockWidth?: number; lockHeight?: number } = {},
): number {
    if (c.isAudioOnly) return 10
    if (c.kind === 'flv' && isIncompatibleFlvCodec(c.vcodec)) return 50

    let score = c.vcodec && isIncompatibleFlvCodec(c.vcodec) ? 500_000 : 1_000_000
    if (options.lockQuality && c.quality.toLowerCase() === options.lockQuality.toLowerCase()) {
        score += 400_000
    } else if (
        options.lockWidth &&
        options.lockHeight &&
        c.width === options.lockWidth &&
        c.height === options.lockHeight
    ) {
        score += 250_000
    }

    if (c.pixels > 0) {
        score += Math.min(c.pixels, 8_500_000) / 100
    }
    score += qualityTierScore(c.quality)
    score += Math.max(0, c.level) * 500
    if (c.vbitrate > 0) {
        score += Math.min(c.vbitrate, 20_000_000) / 10_000
    }
    if (options.preferKind) {
        if (c.kind === options.preferKind) score += 50
    } else if (c.kind === 'flv') {
        score += 50
    }
    return score
}

export function extractPullCandidates(pullData: any): Array<TikTokLiveCandidate> {
    if (!pullData || typeof pullData !== 'object') return []
    let streamData: any = pullData.stream_data
    if (typeof streamData === 'string') {
        try {
            streamData = JSON.parse(streamData)
        } catch {
            return []
        }
    }
    const variants = streamData?.data
    if (!variants || typeof variants !== 'object') return []

    const levelMap = new Map<string, number>()
    const qualities: Array<LiveQuality> = Array.isArray(pullData.options?.qualities) ? pullData.options.qualities : []
    for (const q of qualities) {
        if (typeof q?.sdk_key === 'string' && typeof q?.level === 'number') {
            levelMap.set(q.sdk_key, q.level)
        }
    }

    const out: Array<TikTokLiveCandidate> = []
    for (const [key, entry] of Object.entries<any>(variants)) {
        const main = entry?.main
        if (!main || typeof main !== 'object') continue
        let sdkParams: Record<string, any> = {}
        if (typeof main.sdk_params === 'string') {
            try {
                sdkParams = JSON.parse(main.sdk_params)
            } catch {}
        } else if (main.sdk_params && typeof main.sdk_params === 'object') {
            sdkParams = main.sdk_params
        }
        const { width, height, pixels } = parseResolution(sdkParams.resolution)
        const vbitrate = Number(sdkParams.vbitrate || 0) || 0
        const vcodec = String(sdkParams.VCodec || sdkParams.vcodec || '').toLowerCase()
        const level = levelMap.get(key) ?? 0
        const isKeyAo = key.toLowerCase() === 'ao'

        if (typeof main.flv === 'string' && main.flv.trim()) {
            const url = main.flv.trim()
            out.push({
                quality: key,
                kind: 'flv',
                url,
                width,
                height,
                pixels,
                vbitrate,
                vcodec,
                level,
                isAudioOnly: isKeyAo || url.includes('only_audio=1'),
            })
        }
        if (typeof main.hls === 'string' && main.hls.includes('.m3u8')) {
            const url = main.hls.trim()
            out.push({
                quality: key,
                kind: 'hls',
                url,
                width,
                height,
                pixels,
                vbitrate,
                vcodec,
                level,
                isAudioOnly: isKeyAo || url.includes('only_audio=1'),
            })
        }
    }
    return out
}

export function pickHlsPullUrl(pullData: any): string | null {
    const hlsCandidates = extractPullCandidates(pullData)
        .filter((c) => c.kind === 'hls' && !c.isAudioOnly)
        .sort((a, b) => rankLiveCandidate(b, { preferKind: 'hls' }) - rankLiveCandidate(a, { preferKind: 'hls' }))
    return hlsCandidates[0]?.url || null
}

function buildLiveResult(
    roomId: string,
    title: string | undefined,
    candidates: Array<TikTokLiveCandidate>,
): TikTokLiveProbeResult {
    const sortedHls = [...candidates]
        .filter((c) => c.kind === 'hls' && !c.isAudioOnly)
        .sort((a, b) => rankLiveCandidate(b, { preferKind: 'hls' }) - rankLiveCandidate(a, { preferKind: 'hls' }))
    const sortedFlv = [...candidates]
        .filter((c) => c.kind === 'flv' && !c.isAudioOnly)
        .sort((a, b) => rankLiveCandidate(b, { preferKind: 'flv' }) - rankLiveCandidate(a, { preferKind: 'flv' }))
    const bestHls = sortedHls[0]
    const bestFlv = sortedFlv[0]
    const best = bestHls || bestFlv
    if (!bestHls) {
        return {
            live: false,
            roomId,
            flv: bestFlv?.url,
            candidates,
            reason: 'live but no HLS pull url in streamData.pull_data',
        }
    }
    return {
        live: true,
        roomId,
        m3u8: bestHls.url,
        flv: bestFlv?.url,
        quality: best?.quality,
        resolution: best && best.width > 0 && best.height > 0 ? `${best.width}x${best.height}` : undefined,
        title,
        candidates: [...candidates].sort((a, b) => rankLiveCandidate(b) - rankLiveCandidate(a)),
    }
}

export function parseLiveRoomFromHtml(html: string): TikTokLiveProbeResult {
    const block = extractSigiState(html)
    if (!block) {
        return { live: false, reason: 'no SIGI_STATE hydration block (WAF challenge page or layout change)' }
    }
    let sigi: any
    try {
        sigi = JSON.parse(block)
    } catch (error) {
        return {
            live: false,
            reason: `SIGI_STATE JSON parse failed: ${error instanceof Error ? error.message : String(error)}`,
        }
    }
    const liveRoomModule = sigi?.LiveRoom
    if (!liveRoomModule) {
        return {
            live: false,
            reason: sigi?.CurrentRoom
                ? 'not live (hydration has CurrentRoom only, no LiveRoom module)'
                : 'unexpected SIGI_STATE shape (no LiveRoom/CurrentRoom module)',
        }
    }
    const user = liveRoomModule?.liveRoomUserInfo?.user
    if (!user?.uniqueId) {
        return { live: false, reason: 'invalid handle (hydration user has no uniqueId)' }
    }
    const room = liveRoomModule?.liveRoomUserInfo?.liveRoom
    if (!(user.status === 2 && room?.status === 2 && user.roomId)) {
        return {
            live: false,
            roomId: user.roomId ? String(user.roomId) : undefined,
            reason: `not live (user.status=${user.status ?? '?'}, room.status=${room?.status ?? '?'})`,
        }
    }
    const candidates = extractPullCandidates(room?.streamData?.pull_data)
    return buildLiveResult(String(user.roomId), typeof room?.title === 'string' ? room.title : undefined, candidates)
}

export function parseApiLiveUserRoom(rawJson: string): TikTokLiveProbeResult | null {
    let payload: any
    try {
        payload = JSON.parse(rawJson)
    } catch {
        return null
    }
    if (!payload || typeof payload !== 'object' || payload.statusCode === undefined) {
        return null
    }
    const user = payload?.data?.user
    const room = payload?.data?.liveRoom
    if (!user) {
        if (payload.statusCode === 10221 || payload.statusCode === 10202) {
            return { live: false, reason: `invalid handle (api-live statusCode=${payload.statusCode})` }
        }
        return null
    }
    const roomId = user?.roomId ? String(user.roomId) : room?.roomId ? String(room.roomId) : ''
    const userStatus = user?.status
    const roomStatus = room?.status
    if (!(userStatus === 2 && roomStatus === 2 && roomId)) {
        return {
            live: false,
            roomId: roomId || undefined,
            reason: `not live (user.status=${userStatus ?? '?'}, room.status=${roomStatus ?? '?'})`,
        }
    }
    const candidates = extractPullCandidates(room?.streamData?.pull_data)
    return buildLiveResult(roomId, typeof room?.title === 'string' ? room.title : undefined, candidates)
}

export function parseWebcastRoomInfo(rawJson: string): TikTokLiveProbeResult | null {
    let payload: any
    try {
        payload = JSON.parse(rawJson)
    } catch {
        return null
    }
    const data = payload?.data
    if (!data || typeof data !== 'object') return null
    const roomId = String(data.id_str || data.id || '')
    if (data.status !== 2 || !roomId) {
        return {
            live: false,
            roomId: roomId || undefined,
            reason: `not live (webcast room.status=${data.status ?? '?'})`,
        }
    }
    const candidates = extractPullCandidates(data?.stream_url?.live_core_sdk_data?.pull_data)
    return buildLiveResult(roomId, typeof data.title === 'string' ? data.title : undefined, candidates)
}

export interface TikTokLiveProbeOptions {
    cookieString?: string
    /** test seam: replace the page fetch (must return response HTML) */
    fetchPage?: (url: string, headers: Record<string, string>) => Promise<string>
    /** test seam: replace API JSON fetches (api-live/user/room and webcast.tiktokv.com/webcast/room/info) */
    fetchJson?: (url: string, headers: Record<string, string>) => Promise<string>
    timeoutMs?: number
}

function mergeCandidates(
    primary: Array<TikTokLiveCandidate>,
    secondary: Array<TikTokLiveCandidate>,
): Array<TikTokLiveCandidate> {
    const seen = new Set<string>()
    const merged: Array<TikTokLiveCandidate> = []
    for (const c of [...primary, ...secondary]) {
        const key = `${c.quality}|${c.kind}|${c.url.split('?')[0]}`
        if (seen.has(key)) continue
        seen.add(key)
        merged.push(c)
    }
    return merged
}

export async function probeTikTokLiveStatus(
    handle: string,
    options: TikTokLiveProbeOptions = {},
): Promise<TikTokLiveProbeResult> {
    const clean = String(handle || '')
        .trim()
        .replace(/^@+/, '')
    if (!/^[A-Za-z0-9._]+$/.test(clean)) {
        return { live: false, reason: `invalid handle '${handle}'` }
    }
    const timeoutMs = options.timeoutMs ?? TIKTOK_LIVE_HTTP_TIMEOUT_MS
    const baseHeaders: Record<string, string> = {
        'user-agent': UserAgent.LINUX_CHROME,
        'accept-language': 'ja-JP,ja;q=0.9,en-US;q=0.8,en;q=0.7',
        referer: `https://www.tiktok.com/@${clean}`,
    }
    if (options.cookieString?.trim()) {
        baseHeaders.cookie = options.cookieString
    }

    if (options.fetchPage && !options.fetchJson) {
        const url = `https://www.tiktok.com/@${clean}/live`
        try {
            const html = await options.fetchPage(url, {
                'accept-language': 'en-US,en;q=0.9',
                referer: `https://www.tiktok.com/@${clean}`,
                ...(options.cookieString?.trim() ? { cookie: options.cookieString } : {}),
            })
            return parseLiveRoomFromHtml(html)
        } catch (error) {
            return {
                live: false,
                reason: `live page fetch failed: ${error instanceof Error ? error.message : String(error)}`,
            }
        }
    }

    const fetchText = async (url: string, headers: Record<string, string>): Promise<string> => {
        if (options.fetchJson) return options.fetchJson(url, headers)
        const res = await HTTPClient.download_webpage_curl(url, headers, { timeout: timeoutMs })
        return res.text()
    }

    try {
        const apiUrl = `https://www.tiktok.com/api-live/user/room/?aid=1988&sourceType=54&uniqueId=${encodeURIComponent(clean)}`
        const apiRaw = await fetchText(apiUrl, { ...baseHeaders, referer: 'https://www.tiktok.com/' })
        const apiParsed = parseApiLiveUserRoom(apiRaw)
        if (apiParsed) {
            if (!apiParsed.live) {
                return apiParsed
            }
            if (apiParsed.roomId) {
                try {
                    const infoUrl = `https://webcast.tiktokv.com/webcast/room/info/?aid=1233&room_id=${encodeURIComponent(apiParsed.roomId)}`
                    const infoRaw = await fetchText(infoUrl, baseHeaders)
                    const infoParsed = parseWebcastRoomInfo(infoRaw)
                    if (infoParsed?.live && infoParsed.candidates?.length) {
                        const merged = mergeCandidates(infoParsed.candidates, apiParsed.candidates || [])
                        return buildLiveResult(apiParsed.roomId, infoParsed.title || apiParsed.title, merged)
                    }
                } catch {}
            }
            return apiParsed
        }
    } catch {}

    const url = `https://www.tiktok.com/@${clean}/live`
    let html: string
    try {
        if (options.fetchPage) {
            html = await options.fetchPage(url, baseHeaders)
        } else {
            const res = await HTTPClient.download_webpage_curl(url, baseHeaders, { timeout: timeoutMs })
            html = await res.text()
        }
    } catch (error) {
        return { live: false, reason: `live page fetch failed: ${error instanceof Error ? error.message : String(error)}` }
    }
    return parseLiveRoomFromHtml(html)
}
