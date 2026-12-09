/**
 * Modified version of https://unpkg.com/twemoji@13.1.0/dist/twemoji.esm.js.
 */

/*! Copyright Twitter Inc. and other contributors. Licensed under MIT */

const U200D = String.fromCharCode(8205)
const UFE0EFg = /[\uFE0E\uFE0F]/g

export function getIconCode(char: string) {
    return toCodePoint(char.indexOf(U200D) < 0 ? char.replace(UFE0EFg, '') : char)
}

function toCodePoint(unicodeSurrogates: string) {
    const r = []
    let c = 0,
        p = 0,
        i = 0

    while (i < unicodeSurrogates.length) {
        c = unicodeSurrogates.charCodeAt(i++)
        if (p) {
            r.push((65536 + ((p - 55296) << 10) + (c - 56320)).toString(16))
            p = 0
        } else if (55296 <= c && c <= 56319) {
            p = c
        } else {
            r.push(c.toString(16))
        }
    }
    return r.join('-')
}

export const apis = {
    twemoji: (code: string) =>
        'https://cdnjs.cloudflare.com/ajax/libs/twemoji/16.0.1/svg/' + code.toLowerCase() + '.svg',
    openmoji: 'https://cdn.jsdelivr.net/npm/@svgmoji/openmoji@2.0.0/svg/',
    blobmoji: 'https://cdn.jsdelivr.net/npm/@svgmoji/blob@2.0.0/svg/',
    noto: 'https://cdn.jsdelivr.net/gh/svgmoji/svgmoji/packages/svgmoji__noto/svg/',
    fluent: (code: string) =>
        'https://cdn.jsdelivr.net/gh/shuding/fluentui-emoji-unicode/assets/' + code.toLowerCase() + '_color.svg',
    fluentFlat: (code: string) =>
        'https://cdn.jsdelivr.net/gh/shuding/fluentui-emoji-unicode/assets/' + code.toLowerCase() + '_flat.svg',
}

const MAX_EMOJI_CACHE_ENTRIES = 256
const EMOJI_FETCH_TIMEOUT_MS = 10_000
const emojiCache = new Map<string, Promise<string>>()

export function loadEmoji(type: keyof typeof apis, code: string) {
    if (!type || !apis[type]) {
        type = 'twemoji'
    }

    const key = `${type}:${code}`
    const cached = emojiCache.get(key)
    if (cached) {
        emojiCache.delete(key)
        emojiCache.set(key, cached)
        return cached
    }

    const api = apis[type]
    const url = typeof api === 'function' ? api(code) : `${api}${code.toUpperCase()}.svg`
    const pending = fetch(url, { signal: AbortSignal.timeout(EMOJI_FETCH_TIMEOUT_MS) })
        .then((r) => {
            if (!r.ok) {
                throw new Error(`Emoji fetch failed (${r.status}) for ${key}`)
            }
            return r.text()
        })
        .catch((error) => {
            if (emojiCache.get(key) === pending) {
                emojiCache.delete(key)
            }
            throw error
        })

    emojiCache.set(key, pending)
    if (emojiCache.size > MAX_EMOJI_CACHE_ENTRIES) {
        const oldest = emojiCache.keys().next().value
        if (oldest !== undefined) {
            emojiCache.delete(oldest)
        }
    }
    return pending
}
