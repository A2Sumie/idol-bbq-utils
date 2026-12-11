import fs from 'fs'
import path from 'path'
import puppeteer, { Browser, Page } from 'puppeteer-core'
import { Logger } from '@idol-bbq-utils/log'
import {
    applyBrowserProfile,
    resolveBrowserProfile,
    type BrowserMode,
    type BrowserProfileConfig,
    type DeviceProfile,
    type ProfileViewport,
} from '@idol-bbq-utils/spider'
import { ensureDirectoryExists, getBrowserProfileRoot } from '@/utils/directories'

interface BrowserPageRequest {
    browser_mode?: BrowserMode
    device_profile?: DeviceProfile
    session_profile?: string
    extra_headers?: Record<string, string>
    viewport?: Partial<ProfileViewport>
    user_agent?: string
    locale?: string
    timezone?: string
}

interface BrowserRuntimeSession {
    browser: Browser
    mode: BrowserMode
    sessionId: string
    userDataDir: string
    createdAt: number
    lastUsedAt: number
    pagesCreated: number
    activePages: Set<Page>
}

export interface BrowserSessionPoolOptions {
    idleTtlMs?: number
    maxSessionAgeMs?: number
    maxPagesPerSession?: number
    sweepIntervalMs?: number
    evictionBackoffMs?: number
    pageCloseTimeoutMs?: number
    enforceBackoffInTest?: boolean
}

/**
 * How many times {@link BrowserSessionPool.createPage} relaunches a browser when opening a page
 * fails because the pooled browser is dead (e.g. Chrome crashed or was OOM-killed). One relaunch is
 * enough to recover from a stale handle without risking an infinite crash loop.
 */
const CREATE_PAGE_MAX_ATTEMPTS = 2
const BROWSER_CLOSE_TIMEOUT_MS = 5_000
const DEFAULT_PAGE_CLOSE_TIMEOUT_MS = 5_000
// After an eviction the same profile must not cold-start again immediately: a
// crash loop (OOM kill -> relaunch -> kill) is throttled with a short backoff
// so callers queue on the pending launch instead of stacking relaunches.
const DEFAULT_EVICTION_BACKOFF_MS = 30_000
// Close idle profiles so infrequently polled crawlers (TikTok, FC website, etc.)
// do not keep gigabytes of resident Chrome processes running 24x7, while hot
// profiles (X every few minutes) stay warm between consecutive rounds.
const DEFAULT_IDLE_TTL_MS = 8 * 60 * 1000
// Even hot profiles slowly accumulate V8/GPU/renderer memory over hours; recycle
// cleanly once no crawl page is active.
const DEFAULT_MAX_SESSION_AGE_MS = 2 * 60 * 60 * 1000
const DEFAULT_MAX_PAGES_PER_SESSION = 100
const DEFAULT_SWEEP_INTERVAL_MS = 60 * 1000
const MIN_DEV_SHM_BYTES = 256 * 1024 * 1024
const DEFAULT_CHROME_DISK_CACHE_SIZE_BYTES = 128 * 1024 * 1024
const BASE_DISABLED_FEATURES = ['Translate', 'BackForwardCache', 'AcceptCHFrame', 'MediaRouter']

function sanitizeSessionId(value?: string) {
    return (value || 'default').replace(/[^a-zA-Z0-9._-]+/g, '-').replace(/^-+|-+$/g, '') || 'default'
}

export function getDevShmSizeBytes(shmPath = '/dev/shm'): number | undefined {
    try {
        const stat = fs.statfsSync(shmPath)
        const bytes = Number(stat.bsize) * Number(stat.blocks)
        return Number.isFinite(bytes) && bytes > 0 ? bytes : undefined
    } catch {
        return undefined
    }
}

export function shouldDisableDevShmUsage(
    options: {
        envValue?: string
        platform?: NodeJS.Platform
        shmSizeBytes?: number
    } = {},
): boolean {
    const envValue = 'envValue' in options ? options.envValue : process.env.BROWSER_DISABLE_DEV_SHM_USAGE
    const raw = (envValue ?? '').trim().toLowerCase()
    if (raw === '1' || raw === 'true' || raw === 'yes') {
        return true
    }
    if (raw === '0' || raw === 'false' || raw === 'no') {
        return false
    }
    const platform = options.platform ?? process.platform
    if (platform !== 'linux') {
        return false
    }
    const shmSizeBytes = 'shmSizeBytes' in options ? options.shmSizeBytes : getDevShmSizeBytes()
    return shmSizeBytes === undefined || shmSizeBytes < MIN_DEV_SHM_BYTES
}

export function buildChromeIgnoreDefaultArgs(disableDevShmUsage: boolean): string[] {
    return disableDevShmUsage ? ['--enable-automation'] : ['--enable-automation', '--disable-dev-shm-usage']
}

export function buildChromeLaunchArgs(options: {
    noSandbox?: boolean
    disableDevShmUsage?: boolean
    diskCacheDir?: string
    diskCacheSizeBytes?: number
    lang?: string
    windowSize: { width: number; height: number }
    extraArgs?: string[]
}): string[] {
    const disabledFeatures: string[] = [...BASE_DISABLED_FEATURES]
    const seenFeatures = new Set(disabledFeatures)
    const passthroughExtraArgs: string[] = []

    for (const rawArg of options.extraArgs || []) {
        const arg = rawArg.trim()
        if (!arg) {
            continue
        }
        if (arg.startsWith('--disable-features=')) {
            const features = arg
                .slice('--disable-features='.length)
                .split(',')
                .map((item) => item.trim())
                .filter(Boolean)
            for (const feature of features) {
                if (!seenFeatures.has(feature)) {
                    seenFeatures.add(feature)
                    disabledFeatures.push(feature)
                }
            }
            continue
        }
        passthroughExtraArgs.push(arg)
    }

    const hasExtraDiskCacheDir = passthroughExtraArgs.some((arg) => arg.startsWith('--disk-cache-dir='))
    const hasExtraDiskCacheSize = passthroughExtraArgs.some((arg) => arg.startsWith('--disk-cache-size='))

    return [
        options.noSandbox ? '--no-sandbox' : '',
        options.noSandbox ? '--disable-setuid-sandbox' : '',
        options.disableDevShmUsage ? '--disable-dev-shm-usage' : '',
        options.diskCacheDir && !hasExtraDiskCacheDir ? `--disk-cache-dir=${options.diskCacheDir}` : '',
        options.diskCacheDir && options.diskCacheSizeBytes && options.diskCacheSizeBytes > 0 && !hasExtraDiskCacheSize
            ? `--disk-cache-size=${options.diskCacheSizeBytes}`
            : '',
        '--disable-blink-features=AutomationControlled',
        `--disable-features=${disabledFeatures.join(',')}`,
        '--disable-crash-reporter',
        '--no-crash-upload',
        '--disable-popup-blocking',
        '--disable-renderer-backgrounding',
        '--disable-background-timer-throttling',
        '--disable-backgrounding-occluded-windows',
        '--disable-infobars',
        '--window-position=0,0',
        `--window-size=${options.windowSize.width},${options.windowSize.height}`,
        `--lang=${options.lang || 'ja-JP'}`,
        ...passthroughExtraArgs,
    ].filter(Boolean)
}

export async function closePageSafely(
    page: Page | undefined | null,
    timeoutMs = DEFAULT_PAGE_CLOSE_TIMEOUT_MS,
): Promise<void> {
    if (!page || typeof page.close !== 'function') {
        return
    }
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
        await Promise.race([
            Promise.resolve(page.close()),
            new Promise<void>((_, reject) => {
                timer = setTimeout(() => reject(new Error(`page close timed out after ${timeoutMs}ms`)), timeoutMs)
                ;(timer as unknown as { unref?: () => void }).unref?.()
            }),
        ])
    } catch {
        // Detached targets or wedged CDP sessions must not block crawler cleanup.
    } finally {
        if (timer) {
            clearTimeout(timer)
        }
    }
}

export class BrowserSessionPool {
    private readonly sessions = new Map<string, BrowserRuntimeSession>()
    // In-flight launches keyed by sessionKey. Concurrent createPage() calls for the
    // same profile (common at cold start when several crawlers share e.g. x-main)
    // must await one launch instead of each racing to spawn a browser and orphaning
    // the losers of the Map.set() race — that leak stacked dozens of Chrome instances
    // per profile and drove the host into OOM.
    private readonly pendingLaunches = new Map<string, Promise<BrowserRuntimeSession>>()
    // In-flight graceful/eviction closes keyed by sessionKey so a replacement Chrome
    // never launches against a userDataDir whose previous process still holds SingletonLock.
    private readonly pendingCloses = new Map<string, Promise<void>>()
    private readonly evictionBackoff = new Map<string, number>()
    private readonly backoffAbortCallbacks = new Set<() => void>()
    private readonly browserRoot: string
    private readonly log?: Logger
    private readonly idleTtlMs: number
    private readonly maxSessionAgeMs: number
    private readonly maxPagesPerSession: number
    private readonly evictionBackoffMs: number
    private readonly pageCloseTimeoutMs: number
    private readonly enforceBackoffInTest: boolean
    private sweepTimer?: ReturnType<typeof setInterval>
    private closing = false

    constructor(cacheRoot: string, log?: Logger, options: BrowserSessionPoolOptions = {}) {
        this.browserRoot = getBrowserProfileRoot(cacheRoot)
        this.log = log?.child({ subservice: 'BrowserSessionPool' })
        this.idleTtlMs = options.idleTtlMs ?? DEFAULT_IDLE_TTL_MS
        this.maxSessionAgeMs = options.maxSessionAgeMs ?? DEFAULT_MAX_SESSION_AGE_MS
        this.maxPagesPerSession = options.maxPagesPerSession ?? DEFAULT_MAX_PAGES_PER_SESSION
        this.evictionBackoffMs = options.evictionBackoffMs ?? DEFAULT_EVICTION_BACKOFF_MS
        this.pageCloseTimeoutMs = options.pageCloseTimeoutMs ?? DEFAULT_PAGE_CLOSE_TIMEOUT_MS
        this.enforceBackoffInTest = options.enforceBackoffInTest ?? false
        ensureDirectoryExists(this.browserRoot)

        const sweepIntervalMs = options.sweepIntervalMs ?? DEFAULT_SWEEP_INTERVAL_MS
        if (sweepIntervalMs > 0) {
            this.sweepTimer = setInterval(() => {
                this.sweepIdleSessions()
            }, sweepIntervalMs)
            ;(this.sweepTimer as unknown as { unref?: () => void }).unref?.()
        }
    }

    async createPage(request: BrowserPageRequest = {}): Promise<Page> {
        if (this.closing) {
            throw new Error('Browser session pool is closing')
        }
        const resolvedProfile = resolveBrowserProfile(request.device_profile, {
            extraHeaders: request.extra_headers,
            locale: request.locale,
            timezone: request.timezone,
            userAgent: request.user_agent,
            viewport: request.viewport,
        })
        const defaultBrowserMode: BrowserMode =
            process.env.DISPLAY || process.env.ENABLE_XVFB === '1' ? 'headed-xvfb' : 'headless'
        const browserMode =
            request.browser_mode || ((process.env.BROWSER_MODE as BrowserMode | undefined) ?? defaultBrowserMode)
        const sessionId = sanitizeSessionId(request.session_profile || request.device_profile || 'default')
        const sessionKey = `${sessionId}:${browserMode}`

        let lastError: unknown
        for (let attempt = 1; attempt <= CREATE_PAGE_MAX_ATTEMPTS; attempt += 1) {
            if (this.closing) {
                throw new Error('Browser session pool is closing')
            }
            const session = await this.getOrCreateSession(sessionKey, sessionId, browserMode, resolvedProfile)
            let page: Page
            try {
                page = await session.browser.newPage()
            } catch (error) {
                lastError = error
                if (this.isSessionAlive(session) && !this.isBrowserConnectionError(error)) {
                    throw error
                }
                await this.evictSession(sessionKey, session)
                this.log?.warn(
                    `Browser session ${sessionId} (${browserMode}) could not open a page on attempt ${attempt}/${CREATE_PAGE_MAX_ATTEMPTS}; recreating: ${error}`,
                )
                continue
            }

            this.trackPage(sessionKey, session, page)

            try {
                await applyBrowserProfile(page, resolvedProfile.deviceProfile, {
                    userAgent: resolvedProfile.userAgent,
                    viewport: resolvedProfile.viewport,
                    extraHeaders: resolvedProfile.extraHeaders,
                    locale: resolvedProfile.locale,
                    timezone: resolvedProfile.timezone,
                })
            } catch (error) {
                // The browser opened a page but profile setup failed. The browser itself is still
                // usable, so close just this page and surface the error rather than evicting the pool.
                await closePageSafely(page, this.pageCloseTimeoutMs)
                throw error
            }
            session.pagesCreated += 1
            session.lastUsedAt = Date.now()
            return page
        }

        throw lastError instanceof Error ? lastError : new Error(`Failed to create browser page: ${String(lastError)}`)
    }

    sweepIdleSessions(now = Date.now()) {
        if (this.closing) {
            return
        }
        for (const [sessionKey, session] of Array.from(this.sessions.entries())) {
            if (!this.isSessionAlive(session)) {
                void this.evictSession(sessionKey, session)
                continue
            }
            if (session.activePages.size > 0) {
                continue
            }
            if (this.shouldRecycleSession(session, now)) {
                this.log?.info(
                    `Recycling browser session ${session.sessionId} (${session.mode}): age=${Math.round((now - session.createdAt) / 1000)}s pages=${session.pagesCreated}`,
                )
                void this.retireSession(sessionKey, session, 'recycle')
            } else if (this.idleTtlMs > 0 && now - session.lastUsedAt >= this.idleTtlMs) {
                this.log?.info(
                    `Evicting idle browser session ${session.sessionId} (${session.mode}) after ${Math.round((now - session.lastUsedAt) / 1000)}s idle`,
                )
                void this.retireSession(sessionKey, session, 'idle')
            }
        }
    }

    async closeAll() {
        this.closing = true
        if (this.sweepTimer) {
            clearInterval(this.sweepTimer)
            this.sweepTimer = undefined
        }
        for (const abort of Array.from(this.backoffAbortCallbacks)) {
            abort()
        }
        this.backoffAbortCallbacks.clear()
        await Promise.allSettled(Array.from(this.pendingLaunches.values()))
        await Promise.all(
            Array.from(this.sessions.entries()).map(async ([sessionKey, session]) => {
                this.sessions.delete(sessionKey)
                await this.scheduleCloseBrowser(sessionKey, session, `closeAll:${session.sessionId}`)
            }),
        )
        await Promise.allSettled(Array.from(this.pendingCloses.values()))
        this.sessions.clear()
        this.evictionBackoff.clear()
    }

    private shouldRecycleSession(session: BrowserRuntimeSession, now = Date.now()): boolean {
        if (this.maxPagesPerSession > 0 && session.pagesCreated >= this.maxPagesPerSession) {
            return true
        }
        if (this.maxSessionAgeMs > 0 && now - session.createdAt >= this.maxSessionAgeMs) {
            return true
        }
        return false
    }

    private trackPage(sessionKey: string, session: BrowserRuntimeSession, page: Page) {
        session.activePages.add(page)
        session.lastUsedAt = Date.now()
        let released = false
        const releasePage = () => {
            if (released) {
                return
            }
            released = true
            session.activePages.delete(page)
            session.lastUsedAt = Date.now()
            if (!this.closing && session.activePages.size === 0 && this.shouldRecycleSession(session)) {
                this.log?.info(
                    `Recycling browser session ${session.sessionId} (${session.mode}) after page close: pages=${session.pagesCreated}`,
                )
                void this.retireSession(sessionKey, session, 'recycle')
            }
        }
        if (typeof (page as any).once === 'function') {
            ;(page as any).once('close', releasePage)
        }
        if (typeof page.close === 'function') {
            const originalClose = page.close.bind(page)
            const timeoutMs = this.pageCloseTimeoutMs
            ;(page as any).close = async (...args: Parameters<Page['close']>) => {
                let timer: ReturnType<typeof setTimeout> | undefined
                try {
                    return await Promise.race([
                        Promise.resolve(originalClose(...args)),
                        new Promise<never>((_, reject) => {
                            timer = setTimeout(
                                () => reject(new Error(`page close timed out after ${timeoutMs}ms`)),
                                timeoutMs,
                            )
                            ;(timer as unknown as { unref?: () => void }).unref?.()
                        }),
                    ])
                } finally {
                    if (timer) {
                        clearTimeout(timer)
                    }
                    releasePage()
                }
            }
        }
    }

    private waitForBackoff(durationMs: number): Promise<void> {
        return new Promise((resolve) => {
            const finish = () => {
                clearTimeout(timer)
                this.backoffAbortCallbacks.delete(finish)
                resolve()
            }
            const timer = setTimeout(finish, durationMs)
            ;(timer as unknown as { unref?: () => void }).unref?.()
            this.backoffAbortCallbacks.add(finish)
        })
    }

    private async getOrCreateSession(
        sessionKey: string,
        sessionId: string,
        browserMode: BrowserMode,
        profile: BrowserProfileConfig,
    ) {
        if (this.closing) {
            throw new Error('Browser session pool is closing')
        }
        const existing = this.sessions.get(sessionKey)
        if (existing) {
            if (!this.isSessionAlive(existing)) {
                // A previously cached browser is no longer connected; drop it before relaunching so we
                // never hand back a dead handle that would fail on the next newPage() call.
                this.log?.warn(`Browser session ${sessionId} (${browserMode}) is no longer connected; recreating`)
                void this.evictSession(sessionKey, existing)
            } else if (existing.activePages.size === 0 && this.shouldRecycleSession(existing)) {
                this.log?.info(
                    `Recycling browser session ${sessionId} (${browserMode}) before new page: pages=${existing.pagesCreated}`,
                )
                void this.retireSession(sessionKey, existing, 'recycle')
            } else {
                existing.lastUsedAt = Date.now()
                return existing
            }
        }

        // Another caller may already be launching this exact profile (including waiting
        // out an eviction backoff or prior close). Await it; do not race a second Chrome
        // against the same userDataDir and leak the first process.
        const inFlight = this.pendingLaunches.get(sessionKey)
        if (inFlight) {
            return await inFlight
        }
        const replacement = this.sessions.get(sessionKey)
        if (replacement && this.isSessionAlive(replacement)) {
            replacement.lastUsedAt = Date.now()
            return replacement
        }

        const launchPromise = this.launchSessionWithBackoff(sessionKey, sessionId, browserMode, profile).finally(() => {
            if (this.pendingLaunches.get(sessionKey) === launchPromise) {
                this.pendingLaunches.delete(sessionKey)
            }
        })
        this.pendingLaunches.set(sessionKey, launchPromise)
        return await launchPromise
    }

    private async launchSessionWithBackoff(
        sessionKey: string,
        sessionId: string,
        browserMode: BrowserMode,
        profile: BrowserProfileConfig,
    ): Promise<BrowserRuntimeSession> {
        const pendingClose = this.pendingCloses.get(sessionKey)
        if (pendingClose) {
            await pendingClose
        }

        // Throttle relaunches after an eviction so a crash loop cannot cold-start
        // Chrome back-to-back and hammer the host (registered inside pendingLaunches
        // so concurrent callers coalesce instead of launching duplicate browsers).
        const backoffUntil = this.evictionBackoff.get(sessionKey)
        const shouldWaitBackoff =
            backoffUntil && backoffUntil > Date.now() && (this.enforceBackoffInTest || process.env.NODE_ENV !== 'test')
        if (shouldWaitBackoff) {
            await this.waitForBackoff(Math.min(backoffUntil - Date.now(), this.evictionBackoffMs))
        }

        if (this.closing) {
            throw new Error('Browser session pool is closing')
        }

        const userDataDir = path.join(this.browserRoot, `${sessionId}-${browserMode}`)
        ensureDirectoryExists(userDataDir)
        const browser = await this.launchBrowser(browserMode, userDataDir, profile)
        const now = Date.now()
        const runtimeSession: BrowserRuntimeSession = {
            browser,
            mode: browserMode,
            sessionId,
            userDataDir,
            createdAt: now,
            lastUsedAt: now,
            pagesCreated: 0,
            activePages: new Set(),
        }
        if (this.closing) {
            await this.scheduleCloseBrowser(sessionKey, runtimeSession, `closeDuringLaunch:${sessionId}`)
            throw new Error('Browser session pool is closing')
        }
        // Self-heal the pool: if this browser crashes or disconnects later, remove it from the cache
        // so the next request transparently relaunches a fresh browser. The identity check avoids
        // evicting a replacement session that may already have taken this key, and avoids treating
        // graceful idle/recycle retirements (which delete from sessions first) as crashes.
        browser.once('disconnected', () => {
            if (this.sessions.get(sessionKey) === runtimeSession) {
                this.sessions.delete(sessionKey)
                this.evictionBackoff.set(sessionKey, Date.now() + this.evictionBackoffMs)
                this.log?.warn(`Browser session ${sessionId} (${browserMode}) disconnected; evicted from pool`)
                void this.scheduleCloseBrowser(sessionKey, runtimeSession, `disconnect:${sessionId}`)
            }
        })
        this.sessions.set(sessionKey, runtimeSession)
        this.log?.info(`Browser session ready: ${sessionId} (${browserMode})`)
        return runtimeSession
    }

    private isSessionAlive(session: BrowserRuntimeSession): boolean {
        try {
            return session.browser.connected
        } catch {
            return false
        }
    }

    private isBrowserConnectionError(error: unknown) {
        return /connection (?:closed|lost)|target closed|browser has disconnected|session closed|protocol error/i.test(
            error instanceof Error ? error.message : String(error),
        )
    }

    private retireSession(sessionKey: string, session: BrowserRuntimeSession, reason: string): Promise<void> {
        if (this.sessions.get(sessionKey) !== session) {
            return this.pendingCloses.get(sessionKey) ?? Promise.resolve()
        }
        this.sessions.delete(sessionKey)
        return this.scheduleCloseBrowser(sessionKey, session, `${reason}:${session.sessionId}`)
    }

    private evictSession(sessionKey: string, session: BrowserRuntimeSession): Promise<void> {
        if (this.sessions.get(sessionKey) === session) {
            this.sessions.delete(sessionKey)
            this.evictionBackoff.set(sessionKey, Date.now() + this.evictionBackoffMs)
        }
        return this.scheduleCloseBrowser(sessionKey, session, `evict:${session.sessionId}`)
    }

    private scheduleCloseBrowser(sessionKey: string, session: BrowserRuntimeSession, reason: string): Promise<void> {
        const previous = this.pendingCloses.get(sessionKey)
        const closePromise = (previous ? previous.catch(() => null) : Promise.resolve())
            .then(() => this.closeBrowser(session, reason))
            .finally(() => {
                if (this.pendingCloses.get(sessionKey) === closePromise) {
                    this.pendingCloses.delete(sessionKey)
                }
            })
        this.pendingCloses.set(sessionKey, closePromise)
        return closePromise
    }

    private async closeBrowser(session: BrowserRuntimeSession, reason: string) {
        const childProcess = session.browser.process?.()
        let timer: ReturnType<typeof setTimeout> | undefined
        try {
            await Promise.race([
                session.browser.close(),
                new Promise<void>((_, reject) => {
                    timer = setTimeout(
                        () => reject(new Error(`browser close timed out after ${BROWSER_CLOSE_TIMEOUT_MS}ms`)),
                        BROWSER_CLOSE_TIMEOUT_MS,
                    )
                    ;(timer as unknown as { unref?: () => void }).unref?.()
                }),
            ])
        } catch (error) {
            this.log?.warn(`Failed to close browser session ${session.sessionId} (${reason}): ${error}`)
            // CDP may already be disconnected while the OS process remains alive.
            // Kill the Chrome process group first (Linux detached launch) and fall
            // back to killing the direct root process handle.
            if (typeof childProcess?.pid === 'number' && childProcess.pid > 0) {
                try {
                    process.kill(-childProcess.pid, 'SIGKILL')
                } catch {
                    // Fall through to direct child kill when not a process group leader.
                }
            }
            try {
                childProcess?.kill('SIGKILL')
            } catch (killError) {
                this.log?.warn(`Failed to SIGKILL browser session ${session.sessionId}: ${killError}`)
            }
        } finally {
            if (timer) clearTimeout(timer)
        }
    }

    private async launchBrowser(browserMode: BrowserMode, userDataDir: string, profile: BrowserProfileConfig) {
        const executablePath = process.env.PUPPETEER_EXECUTABLE_PATH
        const lang = process.env.BROWSER_LANG || 'ja-JP'
        const extraArgs = (process.env.BROWSER_EXTRA_ARGS || '')
            .split(/\s+/)
            .map((arg) => arg.trim())
            .filter(Boolean)
        const shmSizeBytes = process.platform === 'linux' ? getDevShmSizeBytes() : undefined
        const disableDevShmUsage =
            shouldDisableDevShmUsage({ shmSizeBytes }) || extraArgs.includes('--disable-dev-shm-usage')
        const useShmDiskCache =
            process.platform === 'linux' &&
            !disableDevShmUsage &&
            shmSizeBytes !== undefined &&
            shmSizeBytes >= MIN_DEV_SHM_BYTES
        const diskCacheDir = useShmDiskCache
            ? path.join('/dev/shm/chrome-cache', path.basename(userDataDir))
            : undefined
        if (diskCacheDir) {
            ensureDirectoryExists(diskCacheDir)
        }
        const args = buildChromeLaunchArgs({
            noSandbox: Boolean(process.env.NO_SANDBOX),
            disableDevShmUsage,
            diskCacheDir,
            diskCacheSizeBytes: diskCacheDir ? DEFAULT_CHROME_DISK_CACHE_SIZE_BYTES : undefined,
            lang,
            windowSize: profile.windowSize,
            extraArgs,
        })

        return puppeteer.launch({
            headless: browserMode === 'headless',
            handleSIGINT: false,
            handleSIGHUP: false,
            handleSIGTERM: false,
            args,
            defaultViewport: null,
            ignoreDefaultArgs: buildChromeIgnoreDefaultArgs(disableDevShmUsage),
            userDataDir,
            ...(executablePath ? { executablePath } : { channel: 'chrome' as const }),
        })
    }
}

export type { BrowserMode, BrowserPageRequest, DeviceProfile, ProfileViewport }
