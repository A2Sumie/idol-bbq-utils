import { afterEach, beforeEach, expect, test } from 'bun:test'
import fs from 'fs'
import os from 'os'
import path from 'path'
import {
    BrowserSessionPool,
    buildChromeIgnoreDefaultArgs,
    buildChromeLaunchArgs,
    closePageSafely,
    shouldDisableDevShmUsage,
} from './browser-session-pool'

const originalProfileDir = process.env.BROWSER_PROFILE_DIR
const tmpRoots = new Set<string>()

beforeEach(() => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'browser-pool-test-'))
    tmpRoots.add(dir)
    process.env.BROWSER_PROFILE_DIR = dir
})

afterEach(() => {
    if (originalProfileDir === undefined) {
        delete process.env.BROWSER_PROFILE_DIR
    } else {
        process.env.BROWSER_PROFILE_DIR = originalProfileDir
    }
    for (const dir of tmpRoots) {
        fs.rmSync(dir, { recursive: true, force: true })
    }
    tmpRoots.clear()
})

function makeFakePage() {
    return {
        setUserAgent: async () => {},
        setViewport: async () => {},
        setExtraHTTPHeaders: async () => {},
        emulateTimezone: async () => {},
        setBypassCSP: async () => {},
        evaluateOnNewDocument: async () => {},
        close: async () => {},
    } as any
}

interface FakeBrowserOptions {
    connected?: boolean
    newPage?: () => Promise<any>
}

function makeFakeBrowser(options: FakeBrowserOptions = {}) {
    const listeners = new Map<string, Array<() => void>>()
    const state = {
        connected: options.connected ?? true,
        closeCalls: 0,
    }
    const browser: any = {
        get connected() {
            return state.connected
        },
        newPage: options.newPage ?? (async () => makeFakePage()),
        once(event: string, handler: () => void) {
            const handlers = listeners.get(event) ?? []
            handlers.push(handler)
            listeners.set(event, handlers)
            return browser
        },
        async close() {
            state.closeCalls += 1
            state.connected = false
        },
        // Test helpers
        _state: state,
        _setConnected(value: boolean) {
            state.connected = value
        },
        _emit(event: string) {
            for (const handler of listeners.get(event) ?? []) {
                handler()
            }
        },
    }
    return browser
}

/**
 * Stub the private launchBrowser so no real Chrome is spawned. Returns queued fake browsers in order,
 * falling back to a fresh live fake browser once the queue is drained.
 */
function stubLaunch(pool: BrowserSessionPool, queue: Array<any>) {
    const launched: Array<any> = []
    ;(pool as any).launchBrowser = async () => {
        const browser = queue.shift() ?? makeFakeBrowser()
        launched.push(browser)
        return browser
    }
    return launched
}

test('BrowserSessionPool reuses a live pooled browser across createPage calls', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const browser = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [browser])

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })

    expect(launched).toHaveLength(1)
    expect(browser._state.closeCalls).toBe(0)
})

test('BrowserSessionPool serializes concurrent launches for the same session profile', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const browser = makeFakeBrowser({ connected: true })
    let launchCalls = 0
    let releaseLaunch!: () => void
    const launchGate = new Promise<void>((resolve) => {
        releaseLaunch = resolve
    })
    ;(pool as any).launchBrowser = async () => {
        launchCalls += 1
        await launchGate
        return browser
    }

    const pages = [
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
    ]
    await Promise.resolve()
    expect(launchCalls).toBe(1)
    releaseLaunch()
    await Promise.all(pages)

    expect(launchCalls).toBe(1)
    expect((pool as any).sessions.size).toBe(1)
})

test('BrowserSessionPool relaunches when the cached browser is no longer connected', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const dead = makeFakeBrowser({ connected: true })
    const fresh = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [dead, fresh])

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    // Simulate the pooled Chrome dying between crawls (crash / OOM-kill).
    dead._setConnected(false)
    const page = await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })

    expect(page).toBeDefined()
    expect(launched).toHaveLength(2)
    expect(dead._state.closeCalls).toBeGreaterThanOrEqual(1)
})

test('BrowserSessionPool recovers when newPage fails with a closed connection', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const broken = makeFakeBrowser({
        connected: true,
        newPage: async () => {
            throw new Error('Protocol error: Connection closed.')
        },
    })
    const healthy = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [broken, healthy])

    const page = await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })

    expect(page).toBeDefined()
    expect(launched).toHaveLength(2)
    expect(broken._state.closeCalls).toBeGreaterThanOrEqual(1)
})

test('BrowserSessionPool does not evict a live shared browser for a local newPage error', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const browser = makeFakeBrowser({
        connected: true,
        newPage: async () => {
            throw new Error('temporary page allocation failure')
        },
    })
    const launched = stubLaunch(pool, [browser])

    await expect(pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })).rejects.toThrow(
        'temporary page allocation failure',
    )

    expect(launched).toHaveLength(1)
    expect(browser._state.closeCalls).toBe(0)
    expect((pool as any).sessions.size).toBe(1)
})

test('BrowserSessionPool surfaces the error when every relaunch keeps failing to open a page', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const makeBroken = () =>
        makeFakeBrowser({
            connected: true,
            newPage: async () => {
                throw new Error('Protocol error: Connection closed.')
            },
        })
    stubLaunch(pool, [makeBroken(), makeBroken(), makeBroken()])

    await expect(pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })).rejects.toThrow(
        'Connection closed',
    )
})

test('BrowserSessionPool evicts a session when the browser disconnects', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const first = makeFakeBrowser({ connected: true })
    const second = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [first, second])

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    expect((pool as any).sessions.size).toBe(1)

    // The browser process exits asynchronously; the pool must drop the dead entry.
    first._emit('disconnected')
    expect((pool as any).sessions.size).toBe(0)

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    expect(launched).toHaveLength(2)
})

test('BrowserSessionPool rejects new pages after closeAll begins', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    stubLaunch(pool, [makeFakeBrowser({ connected: true })])
    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await pool.closeAll()

    await expect(pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })).rejects.toThrow(
        'Browser session pool is closing',
    )
})

test('BrowserSessionPool isolates profile directories by browser mode', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const dirs: string[] = []
    ;(pool as any).launchBrowser = async (_mode: string, userDataDir: string) => {
        dirs.push(userDataDir)
        return makeFakeBrowser({ connected: true })
    }

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headless' })

    expect(dirs).toHaveLength(2)
    expect(dirs[0]).not.toBe(dirs[1])
})

test('BrowserSessionPool force-kills an orphan when graceful close fails', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    const browser = makeFakeBrowser({ connected: true })
    let killSignal = ''
    browser.close = async () => {
        throw new Error('CDP disconnected')
    }
    browser.process = () => ({
        kill(signal: string) {
            killSignal = signal
        },
    })
    stubLaunch(pool, [browser])

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await pool.closeAll()

    expect(killSignal).toBe('SIGKILL')
})

test('BrowserSessionPool keeps the browser pooled but closes the page when profile setup fails', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'))
    let pageClosed = 0
    const browser = makeFakeBrowser({
        connected: true,
        newPage: async () => {
            const page = makeFakePage()
            page.setUserAgent = async () => {
                throw new Error('profile boom')
            }
            page.close = async () => {
                pageClosed += 1
            }
            return page
        },
    })
    const launched = stubLaunch(pool, [browser])

    await expect(pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })).rejects.toThrow(
        'profile boom',
    )

    expect(pageClosed).toBe(1)
    // A profile-apply failure does not mean the browser is dead, so it stays pooled.
    expect(launched).toHaveLength(1)
    expect((pool as any).sessions.size).toBe(1)
    expect(browser._state.closeCalls).toBe(0)
})

test('buildChromeLaunchArgs merges duplicate --disable-features flags and disables crash uploads', () => {
    const args = buildChromeLaunchArgs({
        noSandbox: true,
        lang: 'ja-JP',
        windowSize: { width: 1280, height: 800 },
        extraArgs: ['--ignore-gpu-blocklist', '--disable-features=Vulkan,Translate'],
    })

    const disableFeatureArgs = args.filter((arg) => arg.startsWith('--disable-features='))
    expect(disableFeatureArgs).toHaveLength(1)
    expect(disableFeatureArgs[0]).toBe('--disable-features=Translate,BackForwardCache,AcceptCHFrame,MediaRouter,Vulkan')
    expect(args).toContain('--ignore-gpu-blocklist')
    expect(args).toContain('--disable-crash-reporter')
    expect(args).toContain('--no-crash-upload')
    expect(args).not.toContain('--disable-dev-shm-usage')
})

test('shouldDisableDevShmUsage only falls back to --disable-dev-shm-usage on constrained Linux /dev/shm', () => {
    expect(shouldDisableDevShmUsage({ envValue: '', platform: 'linux', shmSizeBytes: 64 * 1024 * 1024 })).toBe(true)
    expect(shouldDisableDevShmUsage({ envValue: '', platform: 'linux', shmSizeBytes: undefined })).toBe(true)
    expect(shouldDisableDevShmUsage({ envValue: '', platform: 'linux', shmSizeBytes: 2 * 1024 * 1024 * 1024 })).toBe(
        false,
    )
    expect(shouldDisableDevShmUsage({ envValue: '', platform: 'darwin', shmSizeBytes: 64 * 1024 * 1024 })).toBe(false)
    expect(shouldDisableDevShmUsage({ envValue: '1', platform: 'linux', shmSizeBytes: 2 * 1024 * 1024 * 1024 })).toBe(
        true,
    )
    expect(shouldDisableDevShmUsage({ envValue: '0', platform: 'linux', shmSizeBytes: 64 * 1024 * 1024 })).toBe(false)
})

test('buildChromeLaunchArgs wires --disable-dev-shm-usage and tmpfs disk cache flags without clobbering overrides', () => {
    const withShm = buildChromeLaunchArgs({
        disableDevShmUsage: false,
        diskCacheDir: '/dev/shm/chrome-cache/x-main-headed-xvfb',
        diskCacheSizeBytes: 128 * 1024 * 1024,
        windowSize: { width: 1280, height: 800 },
    })
    expect(withShm).not.toContain('--disable-dev-shm-usage')
    expect(withShm).toContain('--disk-cache-dir=/dev/shm/chrome-cache/x-main-headed-xvfb')
    expect(withShm).toContain('--disk-cache-size=134217728')

    const fallback = buildChromeLaunchArgs({
        disableDevShmUsage: true,
        windowSize: { width: 1280, height: 800 },
    })
    expect(fallback).toContain('--disable-dev-shm-usage')

    const overridden = buildChromeLaunchArgs({
        disableDevShmUsage: false,
        diskCacheDir: '/dev/shm/chrome-cache/x-main-headed-xvfb',
        diskCacheSizeBytes: 128 * 1024 * 1024,
        windowSize: { width: 1280, height: 800 },
        extraArgs: ['--disk-cache-dir=/custom/cache', '--disk-cache-size=67108864'],
    })
    expect(overridden.filter((arg) => arg.startsWith('--disk-cache-dir='))).toEqual(['--disk-cache-dir=/custom/cache'])
    expect(overridden.filter((arg) => arg.startsWith('--disk-cache-size='))).toEqual(['--disk-cache-size=67108864'])
})

test('buildChromeIgnoreDefaultArgs strips Puppeteer default --disable-dev-shm-usage when shm is enabled', () => {
    expect(buildChromeIgnoreDefaultArgs(false)).toEqual(['--enable-automation', '--disable-dev-shm-usage'])
    expect(buildChromeIgnoreDefaultArgs(true)).toEqual(['--enable-automation'])
})

test('BrowserSessionPool serializes concurrent callers across eviction backoff without double launching', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'), undefined, {
        evictionBackoffMs: 40,
        enforceBackoffInTest: true,
        sweepIntervalMs: 0,
    })
    const first = makeFakeBrowser({ connected: true })
    const second = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [first, second])

    await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    first._emit('disconnected')

    await Promise.all([
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
        pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' }),
    ])

    expect(launched).toHaveLength(2)
    expect((pool as any).sessions.size).toBe(1)
    await pool.closeAll()
})

test('BrowserSessionPool aborts backoff and closes mid-launch browser on closeAll', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'), undefined, {
        sweepIntervalMs: 0,
    })
    const lateBrowser = makeFakeBrowser({ connected: true })
    let releaseLaunch!: () => void
    ;(pool as any).launchBrowser = async () => {
        await new Promise<void>((resolve) => {
            releaseLaunch = resolve
        })
        return lateBrowser
    }

    const pendingPage = pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await Promise.resolve()

    const closing = pool.closeAll()
    releaseLaunch()

    await expect(pendingPage).rejects.toThrow('Browser session pool is closing')
    await closing
    expect(lateBrowser._state.closeCalls).toBe(1)
    expect((pool as any).sessions.size).toBe(0)
})

test('BrowserSessionPool evicts idle sessions only when no active page is open and without crash backoff', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'), undefined, {
        idleTtlMs: 5_000,
        sweepIntervalMs: 0,
    })
    const first = makeFakeBrowser({ connected: true })
    const second = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [first, second])

    const page = await pool.createPage({ session_profile: 'tiktok-main', browser_mode: 'headed-xvfb' })
    // Active page open -> must NOT be evicted even if clock advances past idleTtlMs.
    pool.sweepIdleSessions(Date.now() + 60_000)
    expect((pool as any).sessions.size).toBe(1)
    expect(first._state.closeCalls).toBe(0)

    await page.close()
    pool.sweepIdleSessions(Date.now() + 60_000)
    await Promise.allSettled(Array.from((pool as any).pendingCloses.values()))

    expect((pool as any).sessions.size).toBe(0)
    expect(first._state.closeCalls).toBe(1)
    // Graceful idle retirement must not install crash-loop backoff.
    expect((pool as any).evictionBackoff.size).toBe(0)

    await pool.createPage({ session_profile: 'tiktok-main', browser_mode: 'headed-xvfb' })
    expect(launched).toHaveLength(2)
    await pool.closeAll()
})

test('BrowserSessionPool recycles a session once maxPagesPerSession is reached and pages close', async () => {
    const pool = new BrowserSessionPool(path.join(os.tmpdir(), 'unused'), undefined, {
        maxPagesPerSession: 2,
        sweepIntervalMs: 0,
    })
    const first = makeFakeBrowser({ connected: true })
    const second = makeFakeBrowser({ connected: true })
    const launched = stubLaunch(pool, [first, second])

    const p1 = await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    await p1.close()
    expect(first._state.closeCalls).toBe(0)

    const p2 = await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    expect(first._state.closeCalls).toBe(0)
    await p2.close()
    await Promise.allSettled(Array.from((pool as any).pendingCloses.values()))

    expect(first._state.closeCalls).toBe(1)
    expect((pool as any).sessions.size).toBe(0)

    const p3 = await pool.createPage({ session_profile: 'x-main', browser_mode: 'headed-xvfb' })
    expect(launched).toHaveLength(2)
    await closePageSafely(p3)
    await pool.closeAll()
})
