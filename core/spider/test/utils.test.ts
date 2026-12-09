import { expect, test } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'fs'
import { join } from 'path'
import { tmpdir } from 'os'
import { BaseSpider } from '../src/spiders/base'
import { Platform } from '../src/types'
import {
    auditNetscapeCookieFile,
    buildCookieHeaderForHost,
    getCookieString,
    HTTPClient,
    HttpStatusError,
    HttpTimeoutError,
    parseNetscapeCookieToPuppeteerCookie,
    SimpleExpiringCache,
} from '../src/utils'

function withCookieFile(content: string, run: (file: string) => void) {
    const dir = mkdtempSync(join(tmpdir(), 'idol-bbq-cookie-test-'))
    try {
        const file = join(dir, 'cookies.txt')
        writeFileSync(file, content)
        run(file)
    } finally {
        rmSync(dir, { recursive: true, force: true })
    }
}

test('Netscape cookie parser skips comments, malformed rows, and expired cookies by default', () => {
    withCookieFile(
        [
            '# Netscape HTTP Cookie File',
            '.example.com\tTRUE\t/\tTRUE\t1000\texpired\told',
            '.example.com\tTRUE\t/\tTRUE\t4102444800\tvalid\tnew',
            'malformed row',
            '',
        ].join('\n'),
        (file) => {
            const cookies = parseNetscapeCookieToPuppeteerCookie(file, { now: 2000 })

            expect(cookies).toEqual([
                {
                    name: 'valid',
                    value: 'new',
                    domain: '.example.com',
                    path: '/',
                    expires: 4102444800,
                    httpOnly: false,
                    secure: true,
                },
            ])
            expect(getCookieString(cookies)).toBe('valid=new')
        },
    )
})

test('getCookieString skips expired cookies but keeps session and future cookies', () => {
    const now = Math.floor(Date.now() / 1000)
    const cookies = [
        { name: 'expired', value: 'old', domain: '.youtube.com', expires: now - 3600 },
        { name: 'session', value: 'session-value', domain: '.youtube.com', expires: -1 },
        { name: 'fresh', value: 'new', domain: '.youtube.com', expires: now + 3600 },
    ]
    expect(getCookieString(cookies)).toBe('session=session-value;fresh=new')
})

test('buildCookieHeaderForHost enforces host-only matching and deduplicates by domain specificity', () => {
    const now = 2000
    const cookies = [
        { name: 'msToken', value: 'domain-token', domain: '.tiktok.com', expires: 4000 },
        { name: 'msToken', value: 'www-token', domain: 'www.tiktok.com', expires: 4000 },
        { name: 'sessionid', value: 'sess123', domain: '.tiktok.com', expires: 4000 },
        { name: 'expired', value: 'old', domain: '.tiktok.com', expires: 1000 },
        { name: 'other', value: 'nope', domain: '.example.com', expires: 4000 },
    ] as any

    const wwwHeader = buildCookieHeaderForHost(cookies, 'www.tiktok.com', { now })
    expect(wwwHeader).toBe('msToken=www-token; sessionid=sess123')

    const cdnHeader = buildCookieHeaderForHost(cookies, 'v16-webapp-prime.tiktok.com', { now })
    expect(cdnHeader).toBe('msToken=domain-token; sessionid=sess123')
})

test('Netscape cookie parser preserves HttpOnly cookies and can include expired rows for audits', () => {
    withCookieFile(
        [
            '#HttpOnly_.x.com\tTRUE\t/\tTRUE\t1000\tct0\tcsrf-token',
            '.x.com TRUE / FALSE 3000 auth_token auth value with spaces',
        ].join('\n'),
        (file) => {
            const cookies = parseNetscapeCookieToPuppeteerCookie(file, { includeExpired: true, now: 2000 })

            expect(cookies).toEqual([
                {
                    name: 'ct0',
                    value: 'csrf-token',
                    domain: '.x.com',
                    path: '/',
                    expires: 1000,
                    httpOnly: true,
                    secure: true,
                },
                {
                    name: 'auth_token',
                    value: 'auth value with spaces',
                    domain: '.x.com',
                    path: '/',
                    expires: 3000,
                    httpOnly: false,
                    secure: false,
                },
            ])
        },
    )
})

test('Netscape cookie parser keeps session cookies loadable by omitting expires', () => {
    withCookieFile(['.tiktok.com\tTRUE\t/\tTRUE\t0\ttt_csrf_token\tcsrf-token'].join('\n'), (file) => {
        const cookies = parseNetscapeCookieToPuppeteerCookie(file, { now: 2000 })

        expect(cookies).toEqual([
            {
                name: 'tt_csrf_token',
                value: 'csrf-token',
                domain: '.tiktok.com',
                path: '/',
                httpOnly: false,
                secure: true,
            },
        ])
        expect(cookies[0]).not.toHaveProperty('expires')
    })
})

test('Netscape cookie audit returns no-value metadata', () => {
    withCookieFile(
        [
            '# Netscape HTTP Cookie File',
            '#HttpOnly_.x.com\tTRUE\t/\tTRUE\t3000\tct0\tcsrf-token',
            '.x.com\tTRUE\t/\tTRUE\t1000\tgt\told-guest-token',
            '.x.com\tTRUE\t/\tFALSE\t0\tlang\tja',
            'malformed row',
        ].join('\n'),
        (file) => {
            const audit = auditNetscapeCookieFile(file, { now: 2000 })

            expect(audit).toEqual({
                total_cookie_rows: 4,
                usable_cookie_count: 2,
                expired_cookie_count: 1,
                session_cookie_count: 1,
                malformed_cookie_count: 1,
                http_only_cookie_count: 1,
                domains: ['x.com'],
                cookie_names: ['ct0', 'lang'],
            })
            expect(JSON.stringify(audit)).not.toContain('csrf-token')
            expect(JSON.stringify(audit)).not.toContain('old-guest-token')
        },
    )
})

test('SimpleExpiringCache treats ttl as seconds', async () => {
    const cache = new SimpleExpiringCache()

    cache.set('short', 'value', 0.01)
    expect(cache.get('short')).toBe('value')
    await new Promise((resolve) => setTimeout(resolve, 20))

    expect(cache.get('short')).toBeNull()
})

test('SimpleExpiringCache ttl=0 deletes the key instead of storing a tombstone', () => {
    const cache = new SimpleExpiringCache()
    cache.set('gone', 'value', 0)
    expect(cache.get('gone')).toBeNull()
    expect((cache as any).cache.has('gone')).toBeFalse()
})

test('HTTPClient throws status errors for non-2xx responses by default', async () => {
    const originalFetch = globalThis.fetch
    globalThis.fetch = (async () => new Response('blocked', { status: 429 })) as any

    try {
        await expect(HTTPClient.download_webpage('https://example.com/rate-limited')).rejects.toBeInstanceOf(
            HttpStatusError,
        )
    } finally {
        globalThis.fetch = originalFetch
    }
})

test('HTTPClient bounds hanging requests with HttpTimeoutError', async () => {
    const originalFetch = globalThis.fetch
    globalThis.fetch = (async (_url: string, init?: RequestInit) =>
        new Promise((_resolve, reject) => {
            init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), {
                once: true,
            })
        })) as any

    try {
        await expect(
            HTTPClient.download_webpage('https://example.com/slow', {}, { timeout: 1 }),
        ).rejects.toBeInstanceOf(HttpTimeoutError)
    } finally {
        globalThis.fetch = originalFetch
    }
})

test('BaseSpider.crawl scopes trace_id per call without chaining spider.log', async () => {
    let childCalls = 0
    const seenTraceIds: Array<string | undefined> = []

    const makeLogger = (meta: Record<string, unknown> = {}): any => ({
        meta,
        child(extra: Record<string, unknown>) {
            childCalls += 1
            return Object.assign(Object.create(this), {
                meta: { ...meta, ...extra },
            })
        },
        info() {
            seenTraceIds.push(this.meta.trace_id as string | undefined)
        },
    })

    class DummySpider extends BaseSpider {
        BASE_URL = 'https://example.com/'
        protected async _crawl(url: string): Promise<any> {
            await new Promise((resolve) => setTimeout(resolve, url.endsWith('a') ? 15 : 5))
            this.log?.info('crawled')
            return []
        }
    }

    const rootLog = makeLogger({ service: 'test' })
    const spider = new DummySpider(rootLog).init()
    const baseLogBefore = spider.log

    const protoDepth = (obj: any) => {
        let depth = 0
        let cur = obj
        while (cur && cur !== Object.prototype) {
            depth += 1
            cur = Object.getPrototypeOf(cur)
        }
        return depth
    }
    const initialDepth = protoDepth(baseLogBefore)

    for (let i = 0; i < 20; i += 1) {
        await spider.crawl('https://example.com/x', undefined, `seq-${i}`)
    }
    await Promise.all([
        spider.crawl('https://example.com/a', undefined, 'conc-a'),
        spider.crawl('https://example.com/b', undefined, 'conc-b'),
    ])

    expect(spider.log).toBe(baseLogBefore)
    expect(protoDepth(spider.log)).toBe(initialDepth)
    expect(childCalls).toBe(1 + 22)
    expect(seenTraceIds).toContain('conc-a')
    expect(seenTraceIds).toContain('conc-b')
    expect(seenTraceIds.at(-2)).toBe('conc-b')
    expect(seenTraceIds.at(-1)).toBe('conc-a')
})

test('SimpleExpiringCache replaces timers on overwrite and enforces maxEntries', () => {
    const cache = new SimpleExpiringCache(3)
    const originalClearTimeout = globalThis.clearTimeout
    let cleared = 0
    globalThis.clearTimeout = ((id: any) => {
        cleared += 1
        return originalClearTimeout(id)
    }) as typeof clearTimeout

    try {
        cache.set('k1', 'v1', 60)
        cache.set('k1', 'v2', 60)
        expect(cleared).toBe(1)
        expect(cache.get('k1')).toBe('v2')

        cache.set('k2', 'v2', 60)
        cache.set('k3', 'v3', 60)
        cache.set('k4', 'v4', 60)

        expect(cache.cache.size).toBe(3)
        expect(cache.get('k1')).toBeNull()
        expect(cache.get('k4')).toBe('v4')
        cache.clear()
        expect(cache.cache.size).toBe(0)
    } finally {
        globalThis.clearTimeout = originalClearTimeout
    }
})
