import { Platform } from '@/types'
import type { GenericMediaInfo, GenericArticle, GenericFollows, TaskType, TaskTypeResult, CrawlEngine } from '@/types'
import { BaseSpider, waitForResponse } from './base'
import { Page } from 'puppeteer-core'

import { JSONPath } from 'jsonpath-plus'
import { buildCookieHeaderForHost, HTTPClient, SimpleExpiringCache, UserAgent } from '@/utils'

const TIKTOK_HTTP_TIMEOUT_MS = 15000
const TIKTOK_BROWSER_HYDRATE_ATTEMPTS = 3
const TIKTOK_BROWSER_HYDRATE_POLL_MS = 5000
const TIKTOK_HYDRATE_BACKOFF_MS = [5000, 12000, 30000]
const TIKTOK_SECUID_CACHE_TTL_S = 6 * 60 * 60
const TIKTOK_INVALID_HANDLE_CACHE_TTL_S = 24 * 60 * 60
const TIKTOK_CREATOR_TRANSIENT_STATUS_CODES = new Set([10102])
const TIKTOK_CREATOR_RETRY_DELAY_MS = 1000
const DEFAULT_DOWNLOAD_WEBPAGE = HTTPClient.download_webpage
const DEFAULT_DOWNLOAD_WEBPAGE_CURL = HTTPClient.download_webpage_curl

class TiktokInvalidHandleError extends Error {
    readonly code = 'tiktok_invalid_handle'

    constructor(handle: string) {
        super(`TikTok handle @${handle} appears to not exist (tiktok_invalid_handle)`)
        this.name = 'TiktokInvalidHandleError'
    }
}

enum ArticleTypeEnum {
    /**
     * basic page: https://www.tiktok.com/api/post/item_list/
     */
    POST = 'post',
}

class TiktokSpider extends BaseSpider {
    // extends from XBaseSpider regex
    static _VALID_URL =
        /^(https:\/\/)?(www\.)?tiktok\.com\/@(?<id>[A-Za-z0-9._]+)(?:\/video\/(?<videoId>\d+)\/?)?(?:\?.*)?$/i
    static _PLATFORM = Platform.TikTok
    BASE_URL: string = 'https://www.tiktok.com/'
    NAME: string = 'Tiktok Generic Spider'

    protected cache: SimpleExpiringCache = new SimpleExpiringCache()
    private expire: number = 60 * 3 // 3 minutes

    async _crawl<T extends TaskType>(
        url: string,
        page: Page | undefined,
        config: {
            task_type: T
            crawl_engine: CrawlEngine
            sub_task_type?: Array<string>
            cookieString?: string
        },
    ): Promise<TaskTypeResult<T, Platform.TikTok>> {
        const result = super._match_valid_url(url, TiktokSpider)?.groups
        if (!result) {
            throw new Error(`Invalid URL: ${url}`)
        }
        let random_hex7 = this.cache.get('random_hex7')
        if (!random_hex7) {
            random_hex7 = TiktokApiJsonParser.randomHexString(7)
            this.cache.set('random_hex7', random_hex7, this.expire)
        }
        let device_id = this.cache.get('device_id')
        if (!device_id) {
            device_id = TiktokApiJsonParser.randomDeviceId().toString()
            this.cache.set('device_id', device_id, this.expire)
        }
        const { id, videoId } = result
        const _url = `${this.BASE_URL}@${id}`
        const videoUrl = videoId ? `${_url}/video/${videoId}/` : null
        const cookieString =
            config.cookieString ||
            (page ? buildCookieHeaderForHost(await page.browserContext().cookies(), 'www.tiktok.com') || undefined : undefined)
        const { task_type } = config
        if (task_type === 'article') {
            this.log?.info(videoUrl ? 'Trying to grab video.' : 'Trying to grab posts.')
            const res = videoUrl
                ? await TiktokApiJsonParser.grabVideo(videoUrl, page, cookieString)
                : await TiktokApiJsonParser.grabPosts(
                      _url,
                      random_hex7,
                      Number(device_id),
                      page,
                      cookieString,
                      this.cache,
                  )
            return res as TaskTypeResult<T, Platform.TikTok>
        }

        if (task_type === 'follows') {
            this.log?.info('Trying to grab follows.')
            return [
                await TiktokApiJsonParser.grabFollowsNumber(_url, random_hex7, Number(device_id), page, cookieString),
            ] as TaskTypeResult<T, Platform.TikTok>
        }

        throw new Error('Invalid task type')
    }
}

namespace TiktokApiJsonParser {
    const BelowRange = 7250000000000000000
    const AboveRange = 7351147085025500000
    const _API_BASE_URL = 'https://www.tiktok.com/api/creator/item_list/'

    const hex_digits = '0123456789abcdefABCDEF'

    export function randomHexString(length: number): string {
        return Array.from({ length }, () => hex_digits[Math.floor(Math.random() * hex_digits.length)]).join('')
    }

    export function randomDeviceId(): number {
        return Math.floor(Math.random() * (AboveRange - BelowRange + 1) + BelowRange)
    }

    async function checkLogin(page: Page) {
        const login_form = await page.waitForSelector('form[id="loginForm"]', { timeout: 1000 }).catch(() => null)
        if (login_form) {
            throw new Error('You need to login first, check your cookies')
        }
    }

    async function checkSomethingWrong(page: Page) {
        const main_frame_error = await page
            .waitForSelector('div[id="main-frame-error"]', { timeout: 1000 })
            .catch(() => null)
        if (main_frame_error) {
            const error_content = (await main_frame_error.evaluate((e) => e.textContent))?.replace(/\s+/g, ' ')
            throw new Error(`Something wrong on the page: ${error_content}`)
        }
    }

    function buildHeaders(url: string, cookieString?: string): Record<string, string> {
        const headers: Record<string, string> = {
            'user-agent': UserAgent.LINUX_CHROME,
            'accept-language': 'en-US,en;q=0.9',
            referer: url,
        }
        if (cookieString?.trim()) {
            headers.cookie = cookieString
        }
        return headers
    }

    function shouldUseCurlTransport(): boolean {
        return (
            HTTPClient.download_webpage_curl !== DEFAULT_DOWNLOAD_WEBPAGE_CURL ||
            HTTPClient.download_webpage === DEFAULT_DOWNLOAD_WEBPAGE
        )
    }

    async function fetchTikTok(
        url: string,
        headers: Record<string, string>,
        options: { timeout?: number; throwOnError?: boolean } = {},
    ): Promise<Response> {
        const requestOptions = {
            timeout: options.timeout ?? TIKTOK_HTTP_TIMEOUT_MS,
            throwOnError: options.throwOnError,
        }
        if (shouldUseCurlTransport()) {
            return HTTPClient.download_webpage_curl(url, headers, requestOptions)
        }
        return HTTPClient.download_webpage(url, headers, requestOptions)
    }

    type TikTokUserRoomMeta = {
        secUid: string | null
        uniqueId: string
        nickname: string
        followerCount: number | null
    }

    export async function resolveUserRoomMeta(
        handle: string,
        refererUrl: string,
        cookieString?: string,
    ): Promise<TikTokUserRoomMeta | null> {
        const cleanHandle = normalizeHandle(handle)
        if (!cleanHandle || !shouldUseCurlTransport()) {
            return null
        }
        try {
            const apiUrl = `https://www.tiktok.com/api-live/user/room/?aid=1988&sourceType=54&uniqueId=${encodeURIComponent(cleanHandle)}`
            const res = await HTTPClient.download_webpage_curl(apiUrl, buildHeaders(refererUrl, cookieString), {
                timeout: TIKTOK_HTTP_TIMEOUT_MS,
                throwOnError: false,
            })
            if (res.status !== 200) {
                return null
            }
            const json: any = await res.json()
            if (json?.statusCode !== 0 || !json?.data?.user) {
                return null
            }
            const user = json.data.user
            const rawFollowers = json.data?.stats?.followerCount
            const followerCount =
                typeof rawFollowers === 'number' && Number.isFinite(rawFollowers) ? rawFollowers : null
            return {
                secUid: typeof user.secUid === 'string' && user.secUid.trim() ? user.secUid.trim() : null,
                uniqueId: String(user.uniqueId || cleanHandle),
                nickname: String(user.nickname || user.uniqueId || cleanHandle),
                followerCount,
            }
        } catch {
            return null
        }
    }

    function extractUniversalData(text: string): string | null {
        return text.match(/<script\s*id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>([\s\S]*?)<\/script>/)?.[1] || null
    }

    function pickUrl(value: any): string | null {
        if (!value) {
            return null
        }
        if (typeof value === 'string') {
            return value
        }
        if (Array.isArray(value)) {
            return (
                value.find((item) => typeof item === 'string' && item.includes('aweme/v1/play')) ||
                value.find((item) => typeof item === 'string') ||
                null
            )
        }
        return pickUrl(
            value.UrlList ||
                value.url_list ||
                value.PlayAddr?.UrlList ||
                value.playAddr?.url_list ||
                value.Data ||
                value.src,
        )
    }

    async function extractUniversalDataFromLoadedPage(page: Page): Promise<string> {
        for (let attempt = 0; attempt < TIKTOK_BROWSER_HYDRATE_ATTEMPTS; attempt++) {
            await page
                .waitForSelector('script[id="__UNIVERSAL_DATA_FOR_REHYDRATION__"]', {
                    timeout: TIKTOK_BROWSER_HYDRATE_POLL_MS,
                })
                .catch(() => null)
            const browserContent = extractUniversalData(await page.content())
            if (browserContent) {
                return browserContent
            }
            await checkSomethingWrong(page)
            if (attempt < TIKTOK_BROWSER_HYDRATE_ATTEMPTS - 1) {
                // Backoff between hydration polls instead of hammering: the hydration
                // script may be delayed by rate-limiting; linear retries feed the 429s.
                await new Promise((resolve) => setTimeout(resolve, TIKTOK_HYDRATE_BACKOFF_MS[attempt]))
            }
        }

        throw new Error('Cannot find user data (browser hydration missing)')
    }

    async function loadUniversalDataFromBrowser(url: string, page: Page): Promise<string> {
        await page.goto(url, {
            waitUntil: 'domcontentloaded',
        })
        await checkLogin(page)
        await checkSomethingWrong(page)
        return extractUniversalDataFromLoadedPage(page)
    }

    async function loadUniversalData(url: string, page?: Page, cookieString?: string): Promise<string> {
        if (page) {
            try {
                return await loadUniversalDataFromBrowser(url, page)
            } catch (browserError) {
                try {
                    const headers = buildHeaders(url, cookieString)
                    const webpage = await fetchTikTok(url, headers, { timeout: TIKTOK_HTTP_TIMEOUT_MS })
                    const content = extractUniversalData(await webpage.text())
                    if (content) {
                        return content
                    }
                } catch {}
                throw browserError
            }
        }

        const headers = buildHeaders(url, cookieString)
        const webpage = await fetchTikTok(url, headers, { timeout: TIKTOK_HTTP_TIMEOUT_MS })
        const text = await webpage.text()
        const content = extractUniversalData(text)
        if (content) {
            return content
        }

        throw new Error('Cannot find user data (fetch blocked, no browser fallback available)')
    }

    function normalizeMediaUrl(url: string): string {
        return url.replaceAll('\\u0026', '&')
    }

    function extractAllUrls(value: any): string[] {
        if (!value) {
            return []
        }
        if (typeof value === 'string') {
            return value.trim() ? [normalizeMediaUrl(value)] : []
        }
        if (Array.isArray(value)) {
            const strings = value
                .filter((item): item is string => typeof item === 'string' && Boolean(item.trim()))
                .map(normalizeMediaUrl)
            const aweme = strings.filter((item) => item.includes('aweme/v1/play'))
            const rest = strings.filter((item) => !item.includes('aweme/v1/play'))
            return Array.from(new Set([...aweme, ...rest]))
        }
        return extractAllUrls(
            value.UrlList ||
                value.url_list ||
                value.PlayAddr?.UrlList ||
                value.playAddr?.url_list ||
                value.Data ||
                value.src,
        )
    }

    function rankBitrateEntries(bitrateInfo: Array<any>): Array<{ entry: any; url: string }> {
        const scored = bitrateInfo
            .map((entry) => {
                const playAddr = entry?.PlayAddr || entry?.playAddr
                const urls = extractAllUrls(playAddr)
                const primaryUrl = urls[0]
                if (!primaryUrl) {
                    return null
                }
                const width = Number(playAddr?.Width || playAddr?.width || 0)
                const height = Number(playAddr?.Height || playAddr?.height || 0)
                const pixels = width > 0 && height > 0 ? width * height : 0
                const codec = String(entry?.CodecType || entry?.codecType || '').toLowerCase()
                const isH264 = codec.includes('h264') || codec.includes('avc') ? 1 : 0
                const hasAwemePlay = urls.some((u) => u.includes('aweme/v1/play')) ? 1 : 0
                const bitrate = Number(entry?.Bitrate || entry?.bitrate || 0)
                return { entry, url: primaryUrl, hasAwemePlay, pixels, isH264, bitrate }
            })
            .filter((item): item is NonNullable<typeof item> => item !== null)

        scored.sort((a, b) => {
            if (b.hasAwemePlay !== a.hasAwemePlay) return b.hasAwemePlay - a.hasAwemePlay
            if (b.pixels !== a.pixels) return b.pixels - a.pixels
            if (b.isH264 !== a.isH264) return b.isH264 - a.isH264
            return b.bitrate - a.bitrate
        })
        return scored.map(({ entry, url }) => ({ entry, url }))
    }

    function mediaParser(item: any): Array<GenericMediaInfo> {
        const video = item?.video
        if (!video) {
            return []
        }

        const arr = [] as Array<GenericMediaInfo>
        const pushMedia = (type: GenericMediaInfo['type'], value?: unknown) => {
            const url = pickUrl(value)
            if (!url) {
                return
            }
            arr.push({
                type,
                url: normalizeMediaUrl(url),
            })
        }

        // cover
        pushMedia('video_thumbnail', video.cover)
        pushMedia('video_thumbnail', video.originCover)
        pushMedia('video_thumbnail', video.dynamicCover)

        // Emit a single video asset with ordered fallback_urls: highest-resolution
        // aweme/v1/play bitrateInfo first, then lower bitrateInfo tiers, then
        // playAddr / downloadAddr so direct-CDN 403s fall back cleanly without
        // downloading duplicate videos or emitting spurious error logs per post.
        const bitrateInfo = Array.isArray(video.bitrateInfo) ? [...video.bitrateInfo] : []
        const videoUrls: string[] = []
        const pushVideoCandidate = (url: string | null | undefined) => {
            if (!url) return
            const normalized = normalizeMediaUrl(url)
            if (normalized && !videoUrls.includes(normalized)) {
                videoUrls.push(normalized)
            }
        }
        for (const ranked of rankBitrateEntries(bitrateInfo)) {
            pushVideoCandidate(ranked.url)
        }
        pushVideoCandidate(pickUrl(video.playAddr))
        pushVideoCandidate(pickUrl(video.downloadAddr))
        if (videoUrls.length > 0) {
            const videoMedia: GenericMediaInfo = {
                type: 'video',
                url: videoUrls[0]!,
            }
            if (videoUrls.length > 1) {
                videoMedia.fallback_urls = videoUrls.slice(1)
            }
            arr.push(videoMedia)
        }

        const dedup = new Map<string, GenericMediaInfo>()
        for (const media of arr) {
            dedup.set(`${media.type}:${media.url}`, media)
        }
        return Array.from(dedup.values())
    }

    function postParser(item: any): GenericArticle<Platform.TikTok> {
        const author = item?.author
        const media = mediaParser(item)
        return {
            platform: Platform.TikTok,
            a_id: item?.id,
            u_id: author?.uniqueId,
            username: author?.nickname,
            created_at: Number(item?.createTime) || 0,
            content: item?.desc,
            url: `https://www.tiktok.com/@${author?.uniqueId}/video/${item?.id}/`,
            type: ArticleTypeEnum.POST,
            ref: null,
            has_media: media.length > 0,
            media,
            extra: null,
            u_avatar: pickUrl(author?.avatarLarger)?.replace('\\u0026', '&') || null,
        }
    }

    export function postsParser(json: any): Array<GenericArticle<Platform.TikTok>> {
        let items = json?.itemList
        if (!Array.isArray(items)) {
            return []
        }
        return items
            .map(postParser)
            .filter((item: GenericArticle<Platform.TikTok>) => item.a_id && item.u_id && item.created_at > 0)
    }

    function mergePostsById(
        primary: Array<GenericArticle<Platform.TikTok>>,
        secondary: Array<GenericArticle<Platform.TikTok>>,
    ): Array<GenericArticle<Platform.TikTok>> {
        const merged = [...primary]
        const seen = new Set(primary.map((post) => post.a_id))
        for (const post of secondary) {
            if (post.a_id && !seen.has(post.a_id)) {
                seen.add(post.a_id)
                merged.push(post)
            }
        }
        return merged
    }

    function normalizeHandle(value?: string | null) {
        return String(value || '')
            .trim()
            .replace(/^@+/, '')
            .toLowerCase()
    }

    function findUserInfoForHandle(json: any, handle: string) {
        const target = normalizeHandle(handle)
        const candidates = JSONPath({
            path: '$..userInfo',
            json,
            resultType: 'value',
        }) as Array<any>
        return (
            candidates.find(
                (candidate) => normalizeHandle(candidate?.user?.uniqueId || candidate?.user?.username) === target,
            ) || null
        )
    }

    function itemModuleValues(json: any): Array<any> {
        const modules = JSONPath({
            path: '$..ItemModule',
            json,
            resultType: 'value',
        }) as Array<any>
        const first = modules.find((module) => module && typeof module === 'object' && !Array.isArray(module))
        return first ? Object.values(first) : []
    }

    function universalScope(json: any) {
        return json?.__DEFAULT_SCOPE__ || json
    }

    export function videoParser(json: any): Array<GenericArticle<Platform.TikTok>> {
        const scope = universalScope(json)
        const item =
            scope?.['webapp.video-detail']?.itemInfo?.itemStruct || json?.itemInfo?.itemStruct || json?.itemStruct
        return item ? postsParser({ itemList: [item] }) : []
    }

    export function followsParser(json: any): GenericFollows {
        if (!json) {
            throw new Error('Profile format may have changed')
        }
        const userInfo = JSONPath({
            path: "$..['webapp.user-detail'].userInfo",
            json,
            resultType: 'value',
        })[0]
        const user =
            userInfo?.user || json?.data?.userInfo?.user || json?.userInfo?.user || json?.data?.user || json?.user
        const stats =
            userInfo?.stats || json?.data?.userInfo?.stats || json?.userInfo?.stats || json?.data?.stats || json?.stats
        return {
            platform: Platform.TikTok,
            username: user?.nickname || user?.full_name || user?.uniqueId || user?.username || '',
            u_id: user?.uniqueId || user?.username || '',
            followers: stats?.followerCount ?? user?.follower_count ?? 0,
        }
    }

    /**
     *  // ref: https://github.com/yt-dlp/yt-dlp/blob/master/yt_dlp/extractor/tiktok.py
     */
    function _build_web_query(sec_uid: string, cursor: number, device_id: number, random7: string) {
        return {
            aid: '1988',
            app_language: 'en',
            app_name: 'tiktok_web',
            browser_language: 'en-US',
            browser_name: 'Mozilla',
            browser_online: 'true',
            browser_platform: 'Win32',
            browser_version: '5.0 (Windows)',
            channel: 'tiktok_web',
            cookie_enabled: 'true',
            count: '15',
            cursor: cursor,
            device_id: device_id,
            device_platform: 'web_pc',
            focus_state: 'true',
            from_page: 'user',
            history_len: '2',
            is_fullscreen: 'false',
            is_page_visible: 'true',
            language: 'en',
            os: 'windows',
            priority_region: '',
            referer: '',
            region: 'US',
            screen_height: '1080',
            screen_width: '1920',
            secUid: sec_uid,
            type: '1',
            tz_name: 'UTC',
            verifyFp: `verify_${random7}`,
            webcast_language: 'en',
        }
    }

    /**
     * @param url https://www.tiktok.com/@username
     * @description grab common posts from api
     */
    export async function grabPosts(
        url: string,
        random_hex7: string,
        device_id: number,
        page?: Page,
        cookieString?: string,
        cache?: SimpleExpiringCache,
    ): Promise<Array<GenericArticle<Platform.TikTok>>> {
        const handle = url.match(/\/\@([^/?]+)/)?.[1] || ''
        const handleKey = handle.toLowerCase()
        const secUidKey = `secuid:${handleKey}`
        const rejectedKey = `creator_api_rejected:${handleKey}`
        const hydrationKey = `hydration_missing:${handleKey}`
        const invalidHandleKey = `invalid_handle:${handleKey}`
        const cachedSecUid = cache?.get(secUidKey)
        const apiRejectedRecently = Boolean(cache?.get(rejectedKey))
        const hydrationMissingRecently = Boolean(cache?.get(hydrationKey))

        // A handle that already failed user resolution this day is not going to
        // exist on the next schedule slot: fast fail instead of paying a full
        // browser navigation every round.
        if (cache?.get(invalidHandleKey)) {
            throw new TiktokInvalidHandleError(handle)
        }

        // Recent hydration failures with a cached secUid: one API attempt, then fast
        // fail. Re-navigating + re-polling the same broken page (up to ~27s of
        // backoff) and re-running the whole round via the manager retry multiplies
        // the waste without changing the outcome.
        if (hydrationMissingRecently && cachedSecUid) {
            const api = await callCreatorApi(String(cachedSecUid), url, device_id, random_hex7, cookieString)
            if (api.ok) {
                return api.posts
            }
            throw api.error || new Error('TikTok creator API rejected')
        }

        let rejectedSecUid: string | null = null
        let lastApiError: unknown = null
        // API-first: resolve secUid via zero-WAF /api-live/user/room when not yet
        // cached (note: accounts without live room metadata return 19881007, which
        // simply falls through to browser hydration without marking invalid_handle),
        // then query creator/item_list directly so normal polls skip browser navigation.
        let activeSecUid = cachedSecUid ? String(cachedSecUid) : null
        if (!activeSecUid && !apiRejectedRecently && handle && (cookieString?.trim() || !page)) {
            const meta = await resolveUserRoomMeta(handle, url, cookieString)
            if (meta?.secUid) {
                activeSecUid = meta.secUid
                cache?.set(secUidKey, activeSecUid, TIKTOK_SECUID_CACHE_TTL_S)
            }
        }
        if (activeSecUid && !apiRejectedRecently) {
            const api = await callCreatorApi(activeSecUid, url, device_id, random_hex7, cookieString)
            if (api.ok) {
                return api.posts
            }
            rejectedSecUid = activeSecUid
            lastApiError = api.error
        }

        let browserPosts: Array<GenericArticle<Platform.TikTok>> = []
        let browserContent: string | null = null
        let browserLoginError: unknown = null
        if (page) {
            const { cleanup, promise: waitForPosts } = waitForResponse(
                page,
                async (response, { done, fail }) => {
                    if (!response.url().includes('/api/post/item_list/') || response.request().method() !== 'GET') {
                        return
                    }
                    if (response.status() >= 400) {
                        fail(new Error(`Error: ${response.status()}`))
                        return
                    }
                    try {
                        const json = await response.json()
                        if (Array.isArray(json?.itemList)) {
                            done(json)
                        }
                    } catch {}
                },
                TIKTOK_BROWSER_HYDRATE_POLL_MS,
            )
            try {
                await page.goto(url, { waitUntil: 'domcontentloaded' })
                await checkLogin(page)
                await checkSomethingWrong(page)
                const data = await waitForPosts
                if (data.success) {
                    browserPosts = postsParser(data.data)
                }
                // Reuse this navigation for universal data instead of reloading the
                // same profile page: the posts XHR only fires after hydration, so the
                // universal-data script is almost always present by now.
                browserContent = await extractUniversalDataFromLoadedPage(page)
            } catch (error) {
                cleanup()
                if (error instanceof Error && /You need to login first/.test(error.message)) {
                    browserLoginError = error
                }
            }
        }

        let content: string
        if (browserContent) {
            content = browserContent
        } else if (browserLoginError) {
            // The login wall was already rendered once; re-navigating to the same page
            // (and the doomed HTTP fallback) would only repeat the same failure.
            if (browserPosts.length > 0) {
                return browserPosts
            }
            throw browserLoginError
        } else {
            try {
                content = await loadUniversalData(url, page, cookieString)
            } catch (error) {
                if (browserPosts.length > 0) {
                    return browserPosts
                }
                if (/hydration missing/i.test(error instanceof Error ? error.message : String(error)) && cache) {
                    cache.set(hydrationKey, true, 10 * 60)
                }
                throw error
            }
        }
        let universalData: any
        try {
            universalData = JSON.parse(content)
        } catch (error) {
            throw new Error(
                `TikTok universal data JSON parse failed for @${handle}: ${error instanceof Error ? error.message : String(error)}`,
            )
        }
        const userInfo = findUserInfoForHandle(universalData, handle)
        const userItems = Array.isArray(userInfo?.itemList) ? userInfo.itemList : []
        const fallbackItems = userItems.length > 0 ? [] : itemModuleValues(universalData)
        const pagePosts = mergePostsById(
            browserPosts,
            postsParser({ itemList: userItems.length > 0 ? userItems : fallbackItems }),
        )
        const secUid = userInfo?.user?.secUid
        if (secUid && cache) {
            cache.set(secUidKey, secUid, TIKTOK_SECUID_CACHE_TTL_S)
        }
        if (!secUid) {
            // No user detail and no posts for the requested handle means the account
            // does not exist (TikTok still serves a 200 hydration shell for such
            // pages). Cache it as invalid instead of silently returning "no articles"
            // every slot forever.
            if (pagePosts.length === 0) {
                if (cache) {
                    cache.set(invalidHandleKey, true, TIKTOK_INVALID_HANDLE_CACHE_TTL_S)
                }
                throw new TiktokInvalidHandleError(handle)
            }
            return pagePosts
        }
        // Skip the second API call when this round already rejected the same
        // secUid: the unsigned API does not change its answer within one round.
        if (secUid !== rejectedSecUid) {
            const api = await callCreatorApi(String(secUid), url, device_id, random_hex7, cookieString)
            if (api.ok) {
                return mergePostsById(pagePosts, api.posts)
            }
            lastApiError = api.error
        }
        if (pagePosts.length === 0) {
            if (lastApiError) {
                throw lastApiError
            }
            throw new Error('TikTok creator API rejected (cached rejection), no browser posts available')
        }
        // The browser fallback produced posts: remember the rejection briefly so
        // upcoming rounds skip the doomed first call instead of paying it again.
        if (cache) {
            cache.set(rejectedKey, true, 15 * 60)
        }
        return pagePosts
    }

    async function callCreatorApi(
        secUid: string,
        url: string,
        device_id: number,
        random_hex7: string,
        cookieString?: string,
    ): Promise<{ ok: true; posts: Array<GenericArticle<Platform.TikTok>> } | { ok: false; error: unknown }> {
        const query_obj = _build_web_query(secUid, 0, device_id, random_hex7)
        // @ts-ignore
        const query = new URLSearchParams(query_obj)
        const requestUrl = `${_API_BASE_URL}?${query.toString()}`
        const headers = buildHeaders(url, cookieString)
        const maxAttempts = shouldUseCurlTransport() ? 2 : 1
        let lastError: unknown = null

        for (let attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                const res = await fetchTikTok(requestUrl, headers, { timeout: TIKTOK_HTTP_TIMEOUT_MS })
                const json: any = await res.json()
                if (Array.isArray(json?.itemList)) {
                    return { ok: true, posts: postsParser(json) }
                }
                const statusCode = Number(json?.statusCode)
                lastError = new Error(
                    `TikTok creator API returned no itemList (statusCode=${json?.statusCode ?? 'unknown'}); the unsigned API likely rejected the request`,
                )
                if (attempt + 1 < maxAttempts && TIKTOK_CREATOR_TRANSIENT_STATUS_CODES.has(statusCode)) {
                    const retryDelay =
                        HTTPClient.download_webpage_curl !== DEFAULT_DOWNLOAD_WEBPAGE_CURL
                            ? 0
                            : TIKTOK_CREATOR_RETRY_DELAY_MS
                    if (retryDelay > 0) {
                        await new Promise((resolve) => setTimeout(resolve, retryDelay))
                    }
                    continue
                }
                return { ok: false, error: lastError }
            } catch (error) {
                lastError = error
                return { ok: false, error }
            }
        }
        return { ok: false, error: lastError }
    }

    function hasPlayableVideo(articles: Array<GenericArticle<Platform.TikTok>>): boolean {
        return articles.some((article) => article.media?.some((media) => media.type === 'video'))
    }

    async function grabVideoFromPlayer(
        url: string,
        page: Page,
        cookieString?: string,
    ): Promise<Array<GenericArticle<Platform.TikTok>>> {
        const match = url.match(/\/video\/(\d+)/)
        const videoId = match?.[1]
        if (!videoId) {
            return []
        }
        const oembedUrl = `https://www.tiktok.com/oembed?url=${encodeURIComponent(url)}`
        const response = await fetchTikTok(oembedUrl, buildHeaders(url, cookieString), {
            timeout: TIKTOK_HTTP_TIMEOUT_MS,
        })
        const metadata = await response.json()
        if (String(metadata?.embed_product_id || '') !== videoId) {
            return []
        }

        await page.goto(`https://www.tiktok.com/player/v1/${videoId}?autoplay=1&loop=0&music_info=1&description=1`, {
            waitUntil: 'domcontentloaded',
        })
        await checkLogin(page)
        await checkSomethingWrong(page)
        const viewport = page.viewport() || { width: 800, height: 600 }
        await page.mouse.click(Math.floor(viewport.width / 2), Math.floor(viewport.height / 3))
        await page.keyboard.press('Space').catch(() => undefined)
        await page.waitForSelector('video', { timeout: 15000 }).catch(() => null)
        await checkLogin(page)
        await checkSomethingWrong(page)
        const videoUrl = await page
            .$eval('video', (video) => (video as HTMLVideoElement).currentSrc || (video as HTMLVideoElement).src)
            .catch(() => '')
        if (!videoUrl) {
            throw new Error('Cannot find user data (browser hydration missing: player video unavailable)')
        }
        const media: Array<GenericMediaInfo> = []
        if (metadata?.thumbnail_url) {
            media.push({ type: 'video_thumbnail', url: String(metadata.thumbnail_url) })
        }
        media.push({ type: 'video', url: videoUrl })
        const createdAt = Number(metadata?.create_time) || Number(BigInt(videoId) >> 32n)
        if (!createdAt) {
            throw new Error('Cannot determine TikTok video creation time')
        }
        return [
            {
                platform: Platform.TikTok,
                a_id: videoId,
                u_id: String(metadata?.author_unique_id || ''),
                username: String(metadata?.author_name || metadata?.author_unique_id || ''),
                created_at: createdAt,
                content: String(metadata?.title || ''),
                url,
                type: ArticleTypeEnum.POST,
                ref: null,
                has_media: true,
                media,
                extra: null,
                u_avatar: null,
            },
        ]
    }

    export async function grabVideo(
        url: string,
        page?: Page,
        cookieString?: string,
    ): Promise<Array<GenericArticle<Platform.TikTok>>> {
        try {
            const content = await loadUniversalData(url, page, cookieString)
            let articles: Array<GenericArticle<Platform.TikTok>>
            try {
                articles = videoParser(JSON.parse(content))
            } catch (error) {
                throw new Error(
                    `TikTok video JSON parse failed: ${error instanceof Error ? error.message : String(error)}`,
                )
            }
            if (hasPlayableVideo(articles)) {
                return articles
            }
            if (!page && articles.length > 0) {
                return articles
            }
        } catch (error) {
            if (!page) {
                throw error
            }
        }
        if (!page) {
            return []
        }
        return await grabVideoFromPlayer(url, page, cookieString)
    }

    export async function grabFollowsNumber(
        url: string,
        random_hex7: string,
        device_id: number,
        page?: Page,
        cookieString?: string,
    ): Promise<GenericFollows> {
        const handle = url.match(/\/\@([^/?]+)/)?.[1] || ''
        if (handle) {
            const meta = await resolveUserRoomMeta(handle, url, cookieString)
            if (meta && meta.followerCount !== null) {
                return {
                    followers: meta.followerCount,
                    platform: Platform.TikTok,
                    username: meta.nickname,
                    u_id: meta.uniqueId,
                }
            }
        }
        const content = await loadUniversalData(url, page, cookieString)
        let universalData: any
        try {
            universalData = JSON.parse(content)
        } catch (error) {
            throw new Error(
                `TikTok follows universal data JSON parse failed: ${error instanceof Error ? error.message : String(error)}`,
            )
        }
        const userInfo = JSONPath({
            path: "$..['webapp.user-detail'].userInfo",
            json: universalData,
            resultType: 'value',
        })[0]
        return {
            followers: userInfo?.stats?.followerCount,
            platform: Platform.TikTok,
            username: userInfo?.user?.nickname,
            u_id: userInfo?.user?.uniqueId,
        }
    }
}

export { ArticleTypeEnum, TiktokApiJsonParser, TiktokInvalidHandleError }
export { TiktokSpider }
