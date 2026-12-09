import { describe, expect, test } from 'bun:test'
import { Platform } from '@idol-bbq-utils/spider/types'
import { formatArticleAttributionTimeToken, formatArticleTimeToken, formatTime } from '@idol-bbq-utils/render'
import { formatPlatformTag, RenderService, shouldRunYtDlpForArticle } from './render-service'
import { fileURLToPath } from 'url'
import DB from '@/db'
import { MediaToolEnum } from '@/types/media'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs'
import os from 'os'
import path from 'path'
import { inflateSync } from 'zlib'
import { execFileSync } from 'child_process'

process.env.FONTS_DIR = fileURLToPath(new URL('../../../../assets/fonts', import.meta.url))
process.env.RENDER_REMOTE_ASSETS = '0'

const SAMPLE_PNG_DATA_URL =
    'data:image/png;base64,' +
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9s1OtS8AAAAASUVORK5CYII='

const SAMPLE_PROGRESSIVE_JPEG_DATA_URL =
    'data:image/jpeg;base64,' +
    '/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgGBgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQMDAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBD/wgARCAB4AFADAREAAhEBAxEB/8QAFgABAQEAAAAAAAAAAAAAAAAAAAMH/8QAGAEBAQEBAQAAAAAAAAAAAAAAAAQFBgj/2gAMAwEAAhADEAAAAc44z1IAAAAJ3xAAAACehEAAAAJXwgAAACd8QAAAAnfEAAAAJaEIAAAAnfEAAAAJ3xAAAACehCAAAAJ3xAAAACV8QAAAAnfCAAAAJ6EQAAAAnfEAAAAP/8QAFxABAQEBAAAAAAAAAAAAAAAAEQAwQP/aAAgBAQABBQJmZmZmZmZmZmZmZmZmZmZmZmZmZ5WZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmc2ZmZmZmZmZmZmZmZmZmZv//EABYRAQEBAAAAAAAAAAAAAAAAAAATEv/aAAgBAwEBPwHbbbbbbbbbaiiiiiiiiiiiiiiiiiiiiiiiiiiiiijbbbbbbbbbbbbbbbbbbbaiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiijbbbbbbbbbbbbbbbbbbbaiiiiiiiiiiiiiiiiiiiiiiiiiiiiij//EABURAQEAAAAAAAAAAAAAAAAAAAAT/9oACAECAQE/AZpppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppv/8QAFBABAAAAAAAAAAAAAAAAAAAAcP/aAAgBAQAGPwIW/8QAFxABAQEBAAAAAAAAAAAAAAAAEQBQQP/aAAgBAQABPyHIAAAAAABmZmZmZmZmZmZnTAAAAAAAAGZmZmZnvAAAAA//2gAMAwEAAgADAAAAEEkkkkkkkkkgAAAALbbbbUkkkkkkkkkrbbbbdtttttttttiSSSSSSSSSdttttv8A/wD/AP7bbbbQAAAAP//EABcRAQEBAQAAAAAAAAAAAAAAAHEAUED/2gAIAQMBAT8Q0v8AwAAAAP8A3Oc5znOc8kAAAAAAHOc5znOc5znOc5znPvAAAAA//8QAFBEBAAAAAAAAAAAAAAAAAAAAcP/aAAgBAgEBPxAW/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD8AP8A/wD/AP8A/8QAGRABAQEAAwAAAAAAAAAAAAAAAHERMEBQ/9oACAEBAAE/EMMMMMMMMMMeSAAAAB/8pSlKUpSlSlKUpSlK6oAABSlKUpSlKUpSlKUpSkpSlKUpSlSlKUpSlKUpSlKUpSuMAP/Z'

function decodePngPixels(buffer: Buffer) {
    const signature = buffer.subarray(0, 8).toString('hex')
    expect(signature).toBe('89504e470d0a1a0a')

    let offset = 8
    let width = 0
    let height = 0
    let colorType = 0
    const idatChunks: Array<Buffer> = []

    while (offset < buffer.length) {
        const length = buffer.readUInt32BE(offset)
        const type = buffer.subarray(offset + 4, offset + 8).toString('ascii')
        const data = buffer.subarray(offset + 8, offset + 8 + length)
        if (type === 'IHDR') {
            width = data.readUInt32BE(0)
            height = data.readUInt32BE(4)
            expect(data[8]).toBe(8)
            colorType = data[9] || 0
        } else if (type === 'IDAT') {
            idatChunks.push(data)
        } else if (type === 'IEND') {
            break
        }
        offset += length + 12
    }

    const bytesPerPixel = colorType === 6 ? 4 : colorType === 2 ? 3 : 0
    expect(bytesPerPixel).toBeGreaterThan(0)
    const inflated = inflateSync(Buffer.concat(idatChunks))
    const stride = width * bytesPerPixel
    const rows: Array<Buffer> = []
    let sourceOffset = 0

    for (let y = 0; y < height; y += 1) {
        const filter = inflated[sourceOffset]
        sourceOffset += 1
        const row = Buffer.from(inflated.subarray(sourceOffset, sourceOffset + stride))
        const prev = rows[y - 1]
        sourceOffset += stride
        for (let x = 0; x < stride; x += 1) {
            const left = x >= bytesPerPixel ? row[x - bytesPerPixel] || 0 : 0
            const up = prev?.[x] || 0
            const upLeft = x >= bytesPerPixel ? prev?.[x - bytesPerPixel] || 0 : 0
            const paeth = (() => {
                const p = left + up - upLeft
                const pa = Math.abs(p - left)
                const pb = Math.abs(p - up)
                const pc = Math.abs(p - upLeft)
                return pa <= pb && pa <= pc ? left : pb <= pc ? up : upLeft
            })()
            const add =
                filter === 1
                    ? left
                    : filter === 2
                      ? up
                      : filter === 3
                        ? Math.floor((left + up) / 2)
                        : filter === 4
                          ? paeth
                          : 0
            row[x] = (row[x]! + add) & 0xff
        }
        rows.push(row)
    }

    return rows.flatMap((row) => {
        const pixels: Array<[number, number, number, number]> = []
        for (let x = 0; x < row.length; x += bytesPerPixel) {
            pixels.push([row[x] || 0, row[x + 1] || 0, row[x + 2] || 0, bytesPerPixel === 4 ? row[x + 3] || 0 : 255])
        }
        return pixels
    })
}

function readPngSize(buffer: Buffer) {
    expect(buffer.subarray(0, 8).toString('hex')).toBe('89504e470d0a1a0a')
    return {
        width: buffer.readUInt32BE(16),
        height: buffer.readUInt32BE(20),
    }
}

describe('formatPlatformTag', () => {
    test('uses the platform display label for non-card consumers', () => {
        expect(
            formatPlatformTag({
                a_id: '1',
                platform: Platform.X,
                username: '22/7(ナナブンノニジュウニ)',
            }),
        ).toBe('推特 22/7(ナナブンノニジュウニ)')
    })

    test('renders X card headers as name, compact time, then platform', () => {
        const service = new RenderService()
        expect(
            (service as any).formatPlatformFrom({
                a_id: '1',
                platform: Platform.X,
                username: '22/7(ナナブンノニジュウニ)',
                created_at: 1710000000,
            }),
        ).toBe(`22/7(ナナブンノニジュウニ) ${formatArticleTimeToken(1710000000)} 推特`)
    })

    test('keeps the platform prefix for non-X platforms', () => {
        expect(
            formatPlatformTag({
                a_id: '3',
                platform: Platform.Instagram,
                username: '河瀬詩',
            }),
        ).toBe('Instagram 河瀬詩')
    })

    test('uses the body-free website card text for Website img-tag captions', () => {
        const service = new RenderService()
        const text = (service as any).formatPlatformFrom({
            a_id: 'website-blog-caption',
            u_id: '22/7:official-blog',
            platform: Platform.Website,
            username: '三雲遥加',
            created_at: 1710000000,
            type: 'article',
            content: '【心象風景。】\n\nここは本文です。',
            url: 'https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/452591',
            extra: {
                extra_type: 'website_meta',
                data: {
                    site: '22/7',
                    feed: 'official-blog',
                    member: '三雲遥加',
                    title: '心象風景。',
                    time_source: 'crawl_observed',
                },
            },
        })

        expect(text).toContain('【22/7 博客｜三雲遥加】心象風景。')
        expect(text).toContain('22/7官网 博客 抓取于')
        expect(text).toContain('https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/452591')
        expect(text).not.toContain('ここは本文です')
        expect(text).not.toContain('Website')
    })

    test('avoids repeating the platform name when no useful display name exists', () => {
        expect(
            formatPlatformTag({
                a_id: '2',
                platform: Platform.Website,
                username: 'Website',
            }),
        ).toBe('Website')
    })
})

describe('shouldRunYtDlpForArticle', () => {
    test('runs yt-dlp for video posts', () => {
        expect(
            shouldRunYtDlpForArticle({
                media: [
                    { url: 'https://x', type: 'video_thumbnail' },
                    { url: 'https://x', type: 'video' },
                ],
            } as any),
        ).toBe(true)
    })

    test('skips yt-dlp for image-only posts to avoid duplicate media', () => {
        expect(
            shouldRunYtDlpForArticle({
                media: [{ url: 'https://x', type: 'photo' }],
            } as any),
        ).toBe(false)
    })

    test('never runs yt-dlp for TikTok videos (Akamai fingerprint block)', () => {
        expect(
            shouldRunYtDlpForArticle(
                {
                    media: [{ url: 'https://www.tiktok.com/@x/video/1', type: 'video' }],
                } as any,
                Platform.TikTok,
            ),
        ).toBe(false)
    })

    test('handles null/empty articles', () => {
        expect(shouldRunYtDlpForArticle(null)).toBe(false)
        expect(shouldRunYtDlpForArticle({ media: [] } as any)).toBe(false)
    })
})

describe('RenderService text-compact', () => {
    test('raw-text sends the article content verbatim without header or cards', async () => {
        const service = new RenderService()
        const content = [
            '【UIE留言 20260807031746_0af01814】',
            '时间: 2026-08-07T03:17:46.403Z',
            '目标: uie',
            '匿名: 是',
            '允许公开: 否',
            '正文:',
            'test2',
        ].join('\n')
        const result = await service.process(
            {
                id: 3,
                a_id: '20260807031746_0af01814',
                u_id: 'uie:message',
                username: '匿名留言',
                created_at: 1710000000,
                content,
                translation: undefined,
                translated_by: undefined,
                url: 'https://drop.example.com/',
                type: 'article' as any,
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.Website,
            } as any,
            {
                taskId: 'test-uie-raw',
                render_type: 'raw-text',
            },
        )

        expect(result.text).toBe(content)
        expect(result.cardMediaFiles).toEqual([])
        expect(result.textCollapseMode).toBe('none')
    })

    test('shortens X quote metadata without losing the quote signal', async () => {
        const service = new RenderService()
        const expectedTime = formatArticleTimeToken(1710000000)
        const result = await service.process(
            {
                id: 3,
                a_id: 'quote123',
                u_id: 'mao_asaoka227',
                username: '麻丘真央',
                created_at: 1710000000,
                content: '引用コメント',
                translation: undefined,
                translated_by: undefined,
                url: 'https://x.com/mao_asaoka227/status/quote123',
                type: 'quoted' as any,
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-x-quote-compact',
                render_type: 'text-compact',
            },
        )

        const expectedClock = expectedTime.split('(')[0]
        const expectedAttributionTime = formatArticleAttributionTimeToken(1710000000)
        const lines = result.text.split('\n')
        expect(lines[0]).toBe(`@mao_asaoka227 ${expectedClock} 推特引用`)
        expect(lines[1]).toBe('')
        expect(lines.at(-2)).toBe('')
        expect(lines.at(-1)).toBe(`麻丘真央 ${expectedAttributionTime} 推特 引用`)
        expect(result.text).not.toContain('发布推文')
        expect(result.text).not.toContain('引用推文')
    })

    test('keeps compact metadata on one line with @uid and short timestamp', async () => {
        const service = new RenderService()
        const expectedTime = formatArticleTimeToken(1710000000)
        const result = await service.process(
            {
                id: 1,
                a_id: 'abc123',
                u_id: 'kawase_uta',
                username: '河瀬詩',
                created_at: 1710000000,
                content: 'hello world',
                translation: undefined,
                translated_by: undefined,
                url: 'https://www.instagram.com/p/abc123/',
                type: 'post' as any,
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.Instagram,
            } as any,
            {
                taskId: 'test-compact',
                render_type: 'text-compact',
            },
        )

        expect(expectedTime).toContain('ʲᵖ(')
        expect(formatTime(1710000000).startsWith('240310 ')).toBeTrue()
        const expectedClock = expectedTime.split('(')[0]
        const expectedAttributionTime = formatArticleAttributionTimeToken(1710000000)
        const lines = result.text.split('\n')
        expect(lines[0]).toBe(`@kawase_uta ${expectedClock} IG发帖`)
        expect(lines[1]).toBe('')
        expect(lines.at(-2)).toBe('')
        expect(lines.at(-1)).toBe(`河瀬詩 ${expectedAttributionTime} IG 发帖`)
        expect(result.text).toContain('IG')
        expect(result.text).toContain('河瀬詩')
        expect(result.text).toContain('@kawase_uta')
        expect(result.text).toContain('hello world')
        expect(result.text).not.toContain('    ')
        expect(result.text).not.toContain('发布帖子')
    })

    test('merges header and attribution when the article has no text body', async () => {
        const service = new RenderService()
        const expectedTime = formatArticleTimeToken(1710000000)
        const expectedClock = expectedTime.split('(')[0]
        const result = await service.process(
            {
                id: 6,
                a_id: 'ig-story-empty',
                u_id: 'nao_aikawa227',
                username: 'nao_aikawa227',
                created_at: 1710000000,
                content: null,
                translation: undefined,
                translated_by: undefined,
                url: 'https://www.instagram.com/stories/nao_aikawa227/1/',
                type: 'story' as any,
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.Instagram,
            } as any,
            {
                taskId: 'test-empty-story-compact',
                render_type: 'text-compact',
            },
        )

        expect(result.text).toBe(`@nao_aikawa227 ${expectedClock} IG故事`)
        expect(result.text).not.toContain(' / ')
        expect(result.text).not.toContain('（')
    })

    test('uses the same empty-body identity line for other source platforms', async () => {
        const service = new RenderService()
        const expectedClock = formatArticleTimeToken(1710000000).split('(')[0]
        const cases = [
            {
                name: 'x-empty-tweet',
                article: {
                    id: 7,
                    a_id: 'x-empty-tweet',
                    u_id: 'mao_asaoka227',
                    username: '麻丘真央',
                    url: 'https://x.com/mao_asaoka227/status/x-empty-tweet',
                    type: 'tweet',
                    platform: Platform.X,
                },
                expectedText: `麻丘真央 @mao_asaoka227 ${expectedClock} 推特发帖`,
            },
            {
                name: 'website-empty-article',
                article: {
                    id: 8,
                    a_id: 'fc-empty-article',
                    u_id: '22/7:blog',
                    username: '22/7 Blog',
                    url: 'https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/empty',
                    type: 'article',
                    platform: Platform.Website,
                },
                expectedText: `22/7 Blog 22/7:blog ${expectedClock} Web更新`,
            },
        ]

        for (const testCase of cases) {
            const result = await service.process(
                {
                    created_at: 1710000000,
                    content: null,
                    translation: undefined,
                    translated_by: undefined,
                    ref: null,
                    has_media: false,
                    media: [],
                    extra: null,
                    u_avatar: null,
                    ...testCase.article,
                } as any,
                {
                    taskId: testCase.name,
                    render_type: 'text-compact',
                },
            )

            expect(result.text).toBe(testCase.expectedText)
            expect(result.text).not.toContain(' / ')
            expect(result.text).not.toContain('（')
        }
    })

    test('keeps reference separator compact while surrounding article body with blank lines', async () => {
        const service = new RenderService()
        const quoteClock = formatArticleTimeToken(1710000600).split('(')[0]
        const refClock = formatArticleTimeToken(1710000000).split('(')[0]
        const result = await service.process(
            {
                id: 4,
                a_id: 'quote-with-ref',
                u_id: 'satsuki_shiina',
                username: '椎名桜月',
                created_at: 1710000600,
                content: '引用コメント',
                translation: null,
                translated_by: null,
                url: 'https://x.com/satsuki_shiina/status/quote-with-ref',
                type: 'quoted',
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
                ref: {
                    id: 5,
                    a_id: 'quoted-ref',
                    u_id: 'needygirl_anime',
                    username: 'アニメ「NEEDY GIRL OVERDOSE」公式',
                    created_at: 1710000000,
                    content: '第6話\nTurn Around and Count 2 Ten',
                    translation: null,
                    translated_by: null,
                    url: 'https://x.com/needygirl_anime/status/quoted-ref',
                    type: 'tweet',
                    ref: null,
                    has_media: false,
                    media: [],
                    extra: null,
                    u_avatar: null,
                    platform: Platform.X,
                },
            } as any,
            {
                taskId: 'test-compact-ref-separator',
                render_type: 'text-compact',
            },
        )

        expect(result.text).toContain(`@satsuki_shiina ${quoteClock} 推特引用\n\n引用コメント\n\n椎名桜月`)
        expect(result.text).toContain(`推特 引用\n------------\n@needygirl_anime ${refClock} 推特发帖`)
        expect(result.text).not.toContain('\n\n------------')
        expect(result.text).not.toContain('------------\n\n')
    })

    test('truncates overly long YouTube descriptions in compact mode', async () => {
        const service = new RenderService()
        const longDescription = '说明段落'.repeat(120)
        const result = await service.process(
            {
                id: 2,
                a_id: 'yt001',
                u_id: '227SMEJ',
                username: '22/7',
                created_at: 1710000000,
                content: `新视频标题\n\n${longDescription}`,
                translation: undefined,
                translated_by: undefined,
                url: 'https://www.youtube.com/watch?v=yt001',
                type: 'video' as any,
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.YouTube,
            } as any,
            {
                taskId: 'test-youtube-compact',
                render_type: 'text-compact',
            },
        )

        expect(result.text).toContain('新视频标题')
        expect(result.text).toContain('[描述过长，已截断，完整内容请打开链接查看]')
        expect(result.text.length).toBeLessThan(520)
    })

    test('does not repeat website blog title from duplicate extra content', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 22,
                a_id: 'fc-blog-title-dedupe',
                u_id: '22/7:blog',
                username: '22/7 Blog',
                created_at: 1710000000,
                content: '【春のかおり】\n\nブログ本文',
                translation: null,
                translated_by: null,
                url: 'https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/1',
                type: 'article',
                ref: null,
                has_media: false,
                media: [],
                extra: {
                    content: '春のかおり',
                    data: {
                        site: '22/7',
                        feed: 'fc-blog',
                        title: '春のかおり',
                    },
                    extra_type: 'website_meta',
                },
                u_avatar: null,
                platform: Platform.Website,
            } as any,
            {
                taskId: 'test-website-title-dedupe',
                render_type: 'text-compact',
            },
        )

        expect(result.text.match(/春のかおり/g)).toHaveLength(1)
        expect(result.text).not.toContain('~~~')
    })
})

describe('RenderService text-card', () => {
    test('keeps only one thumbnail per video and generates one when missing', () => {
        const service = new RenderService()
        const article = {
            id: 1,
            a_id: 'video-thumbnail-normalize',
            u_id: 'member',
            username: 'member',
            created_at: 1710000000,
            content: null,
            translation: null,
            translated_by: null,
            url: 'https://example.com/video',
            type: 'post',
            ref: null,
            has_media: true,
            media: [],
            extra: null,
            u_avatar: null,
            platform: Platform.Instagram,
        } as any

        const normalizedExisting = (service as any).normalizeVideoThumbnailsForSend(
            [
                {
                    path: '/tmp/video.mp4',
                    media_type: 'video',
                    sourceArticleId: 'video-thumbnail-normalize',
                    sourceUrl: 'https://example.com/video.mp4',
                },
                {
                    path: '/tmp/thumb-1.jpg',
                    media_type: 'video_thumbnail',
                    sourceArticleId: 'video-thumbnail-normalize',
                    sourceUrl: 'https://example.com/video.mp4',
                },
                {
                    path: '/tmp/thumb-2.jpg',
                    media_type: 'video_thumbnail',
                    sourceArticleId: 'video-thumbnail-normalize',
                    sourceUrl: 'https://example.com/video.mp4',
                },
            ],
            article,
        )
        expect(normalizedExisting.filter((item: any) => item.media_type === 'video_thumbnail')).toHaveLength(1)
        expect(normalizedExisting.map((item: any) => item.path)).toEqual(['/tmp/video.mp4', '/tmp/thumb-1.jpg'])
        ;(service as any).generateSingleVideoThumbnail = () => ({
            path: '/tmp/generated-thumb.jpg',
            media_type: 'video_thumbnail',
            sourceArticleId: 'video-thumbnail-normalize',
            sourceUrl: 'https://example.com/video.mp4',
        })
        const normalizedGenerated = (service as any).normalizeVideoThumbnailsForSend(
            [
                {
                    path: '/tmp/video-no-thumb.mp4',
                    media_type: 'video',
                    sourceArticleId: 'video-thumbnail-normalize',
                    sourceUrl: 'https://example.com/video.mp4',
                },
            ],
            article,
        )
        expect(normalizedGenerated.map((item: any) => item.media_type)).toEqual(['video', 'video_thumbnail'])
    })

    test('turns downloaded media files into embeddable card media', () => {
        const service = new RenderService()
        const tempDir = mkdtempSync(path.join(os.tmpdir(), 'render-card-embed-media-'))
        const mediaPath = path.join(tempDir, 'source.png')
        writeFileSync(mediaPath, Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64'))

        try {
            const media = service.buildCardMediaFromRenderedFiles([
                {
                    path: mediaPath,
                    media_type: 'photo',
                    sourceArticleId: 'source-article',
                    sourceUrl: 'https://example.com/source.png',
                    content_hash: 'hash-source',
                },
            ])

            expect(media).toHaveLength(1)
            expect(media[0]?.type).toBe('photo')
            expect(media[0]?.url).toStartWith('data:image/png;base64,')
            expect((media[0] as any)?.width).toBe(1)
            expect((media[0] as any)?.height).toBe(1)
            expect(media[0]?.alt).toContain('source-article')
        } finally {
            rmSync(tempDir, { recursive: true, force: true })
        }
    })

    test('inlines downloaded media before rendering the card', () => {
        const service = new RenderService()
        const tempDir = mkdtempSync(path.join(os.tmpdir(), 'render-card-media-'))
        const mediaPath = path.join(tempDir, 'source.png')
        const sourceUrl = 'https://pbs.twimg.com/media/card-source.jpg'
        writeFileSync(mediaPath, Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64'))

        try {
            const article = {
                id: 10,
                a_id: 'x-card-inline-media',
                u_id: 'mao_asaoka227',
                username: '麻丘真央',
                created_at: 1710000000,
                content: 'おはよう',
                translation: null,
                translated_by: null,
                url: 'https://x.com/mao_asaoka227/status/card',
                type: 'tweet',
                ref: null,
                has_media: true,
                media: [
                    {
                        type: 'photo',
                        url: sourceUrl,
                    },
                ],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any

            const hydrated = (service as any).hydrateArticleMediaForCard(article, [
                {
                    path: mediaPath,
                    media_type: 'photo',
                    sourceArticleId: 'x-card-inline-media',
                    sourceUrl,
                },
            ])

            expect(String(hydrated.media[0]?.url).startsWith('data:image/png;base64,')).toBe(true)
            expect(hydrated.media[0]?.width).toBe(1)
            expect(hydrated.media[0]?.height).toBe(1)
            expect(article.media[0]?.url).toBe(sourceUrl)
        } finally {
            rmSync(tempDir, { recursive: true, force: true })
        }
    })

    test('inlines downloaded media inside website raw html blocks', () => {
        const service = new RenderService()
        const tempDir = mkdtempSync(path.join(os.tmpdir(), 'render-card-html-media-'))
        const mediaPath = path.join(tempDir, 'inline.png')
        writeFileSync(mediaPath, Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64'))

        try {
            const article = {
                id: 14,
                a_id: 'fc-blog-inline-media',
                u_id: 'fc-blog',
                username: 'FC Blog',
                created_at: 1710000000,
                content: 'ブログ本文',
                translation: null,
                translated_by: null,
                url: 'https://nananiji-fc.com/s/n129/diary/detail/1',
                type: 'article',
                ref: null,
                has_media: true,
                media: [],
                extra: {
                    extra_type: 'website_meta',
                    data: {
                        site: '22/7',
                        feed: 'fc-blog',
                        raw_html: '<p>一段目</p><img src="/images/blog-photo.jpg" alt="photo"><p>二段目</p>',
                    },
                    media: [
                        {
                            type: 'photo',
                            url: 'https://nananiji-fc.com/images/blog-photo.jpg',
                        },
                    ],
                },
                u_avatar: null,
                platform: Platform.Website,
            } as any

            const hydrated = (service as any).hydrateArticleMediaForCard(article, [
                {
                    path: mediaPath,
                    media_type: 'photo',
                    sourceArticleId: 'fc-blog-inline-media',
                    sourceUrl: 'https://nananiji-fc.com/images/blog-photo.jpg',
                },
            ])

            expect(String(hydrated.extra.data.raw_html).includes('src="data:image/png;base64,')).toBe(true)
            expect(article.extra.data.raw_html).toContain('src="/images/blog-photo.jpg"')
        } finally {
            rmSync(tempDir, { recursive: true, force: true })
        }
    })

    test('strips nested website album remote images when the card render fallback runs', () => {
        const service = new RenderService()
        const article = {
            id: 20,
            a_id: 'photo:album:photoga:37071',
            u_id: '22/7:photo',
            username: '22/7 Photo',
            created_at: 1710000000,
            content: '【说到夏天！】',
            translation: null,
            translated_by: null,
            url: 'https://nanabunnonijyuuni-mobile.com/s/n110/gallery?ct=photoga',
            type: 'article',
            ref: null,
            has_media: true,
            media: [{ type: 'photo', url: 'https://example.com/root.jpg' }],
            extra: {
                extra_type: 'website_meta',
                data: {
                    site: '22/7',
                    feed: 'photo',
                    title: '说到夏天！',
                    raw_html: '<p>顶层</p><img src="/images/root.jpg" alt="root">',
                    entries: [
                        {
                            member: '相川奈央',
                            bodyHtml: '<p>本文</p><img src="//example.com/entry-1.jpg" alt="e1">',
                            media: [{ type: 'photo', url: 'https://example.com/entry-1.jpg' }],
                        },
                    ],
                },
            },
            u_avatar: 'https://example.com/avatar.jpg',
            platform: Platform.Website,
        } as any

        const { article: stripped, removed } = (service as any).stripRemoteCardMediaForRender(article)

        expect(removed).toBeGreaterThanOrEqual(4)
        expect(stripped.media).toHaveLength(0)
        expect(stripped.u_avatar).toBeNull()
        expect(stripped.extra.data.raw_html).not.toContain('<img')
        expect(stripped.extra.data.entries[0].bodyHtml).not.toContain('<img')
        expect(stripped.extra.data.entries[0].media).toHaveLength(0)
        expect(article.extra.data.entries[0].bodyHtml).toContain('<img')
    })

    test('tolerates media handlers that return null files', async () => {
        const service = new RenderService()
        ;(service as any).handleMedia = async () => ({
            files: null,
            skipReason: undefined,
        })

        const result = await service.process(
            {
                id: 16,
                a_id: 'null-media-files-card',
                u_id: 'member',
                username: 'member',
                created_at: 1710000000,
                content: 'media handler returned null files',
                translation: null,
                translated_by: null,
                url: 'https://x.com/member/status/null-media-files-card',
                type: 'tweet',
                ref: null,
                has_media: true,
                media: [{ type: 'photo', url: SAMPLE_PNG_DATA_URL }],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-null-media-files-card',
                render_type: 'text-card',
                mediaConfig: {
                    type: 'no-storage',
                    use: {
                        tool: MediaToolEnum.DEFAULT,
                    },
                },
            },
        )

        expect(result.originalMediaFiles).toEqual([])
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('renders a card with a fallback badge for unknown platform values', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 17,
                a_id: 'unknown-platform-card',
                u_id: 'member',
                username: 'member',
                created_at: 1710000000,
                content: 'unknown platform should still render',
                translation: null,
                translated_by: null,
                url: 'https://example.com/unknown-platform-card',
                type: 'post',
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: 999,
            } as any,
            {
                taskId: 'test-unknown-platform-card',
                render_type: 'text-card',
            },
        )

        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('retries text-card rendering without remote media when a remote thumbnail breaks card render', async () => {
        const service = new RenderService()
        const renderCalls: Array<any> = []
        ;(service as any).ArticleConverter = {
            articleToImg: async (article: any) => {
                renderCalls.push(article)
                const hasRemoteMedia = (article.media || []).some((media: any) =>
                    String(media.url || '').startsWith('https://'),
                )
                if (hasRemoteMedia) {
                    throw new Error('Unsupported image type: image/webp')
                }
                return Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64')
            },
        }

        const result = await service.process(
            {
                id: 18,
                a_id: 'remote-webp-thumbnail-card',
                u_id: '227SMEJ',
                username: '22/7 OFFICIAL YouTube CHANNEL',
                created_at: 1710000000,
                content: 'remote webp thumbnail should not drop the whole card',
                translation: null,
                translated_by: null,
                url: 'https://www.youtube.com/shorts/remote-webp-thumbnail-card',
                type: 'shorts',
                ref: null,
                has_media: true,
                media: [{ type: 'video_thumbnail', url: 'https://i.ytimg.com/vi/example/oardefault.jpg' }],
                extra: null,
                u_avatar: null,
                platform: Platform.YouTube,
            } as any,
            {
                taskId: 'test-remote-webp-thumbnail-card',
                render_type: 'text-card',
            },
        )

        expect(renderCalls).toHaveLength(2)
        expect(renderCalls[0]?.media).toHaveLength(1)
        expect(renderCalls[1]?.media).toEqual([])
        expect(renderCalls[1]?.has_media).toBe(false)
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('retries message-pack rendering without remote meta media when card dimensions are unavailable', async () => {
        const service = new RenderService()
        const renderCalls: Array<any> = []
        ;(service as any).ArticleConverter = {
            articleToImg: async (article: any) => {
                renderCalls.push(article)
                const meta = JSON.stringify(article.extra?.data || {})
                if (String(article.u_avatar || '').startsWith('https://') || meta.includes('https://')) {
                    throw new Error(
                        'Image size cannot be determined. Please provide the width and height of the image.',
                    )
                }
                return Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64')
            },
        }

        const result = await service.process(
            {
                id: -19,
                a_id: 'summary-card-remote-meta-media',
                u_id: 'message_pack',
                username: '聚合',
                created_at: 1710000000,
                content: '聚合 1条 / 23:20-23:20',
                translation: null,
                translated_by: null,
                url: 'https://x.com/member/status/source',
                type: 'message_pack',
                ref: null,
                has_media: true,
                media: [{ type: 'photo', url: 'https://example.com/root-photo.jpg' }],
                extra: {
                    extra_type: 'message_pack_meta',
                    data: {
                        total: 1,
                        range: '1条 / 23:20-23:20',
                        groups: [
                            {
                                title: '消息串 1条 / 23:20-23:20',
                                avatars: [{ url: 'https://example.com/avatar.jpg', name: 'member' }],
                                items: [
                                    {
                                        index: 1,
                                        text: '@media_member 2320⁹ 推特发帖',
                                        mediaLabel: '#1 图集',
                                        media: [{ type: 'photo', url: 'https://example.com/item-photo.jpg' }],
                                    },
                                ],
                            },
                        ],
                    },
                } as any,
                u_avatar: 'https://example.com/source-avatar.jpg',
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-message-pack-remote-meta-media',
                render_type: 'text-card',
            },
        )

        expect(renderCalls).toHaveLength(2)
        expect(renderCalls[1]?.u_avatar).toBeNull()
        expect(renderCalls[1]?.media).toEqual([])
        expect(renderCalls[1]?.has_media).toBe(false)
        expect(renderCalls[1]?.extra?.data?.groups?.[0]?.avatars?.[0]?.url).toBeUndefined()
        expect(renderCalls[1]?.extra?.data?.groups?.[0]?.items?.[0]?.media).toEqual([])
        expect(renderCalls[1]?.extra?.data?.groups?.[0]?.items?.[0]?.mediaLabel).toBeUndefined()
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('renders progressive jpeg media inside the card instead of a gray tile', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 15,
                a_id: 'progressive-jpeg-card',
                u_id: 'nao_aikawa227',
                username: '22/7 相川奈央',
                created_at: 1710000000,
                content: 'おはよ〜🍓',
                translation: null,
                translated_by: null,
                url: 'https://x.com/nao_aikawa227/status/progressive',
                type: 'tweet',
                ref: null,
                has_media: true,
                media: [
                    {
                        type: 'photo',
                        url: SAMPLE_PROGRESSIVE_JPEG_DATA_URL,
                    },
                ],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-progressive-jpeg-card',
                render_type: 'text-card',
            },
        )

        expect(result.cardMediaFiles).toHaveLength(1)
        const pixels = decodePngPixels(readFileSync(result.cardMediaFiles[0]!.path))
        const saturatedPixels = pixels.filter(([r, g, b, a]) => a > 0 && Math.max(r, g, b) - Math.min(r, g, b) > 60)
        expect(saturatedPixels.length).toBeGreaterThan(10000)

        service.cleanup(result.mediaFiles)
    })

    test('appends a rendered card after the original media', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 11,
                a_id: 'ig-text-card',
                u_id: 'nananijigram22_7',
                username: '22/7',
                created_at: 1710000000,
                content: '短文标题\n\n这里是正文',
                translation: null,
                translated_by: null,
                url: 'https://www.instagram.com/p/card/',
                type: 'post',
                ref: null,
                has_media: true,
                media: [
                    {
                        type: 'photo',
                        url: SAMPLE_PNG_DATA_URL,
                    },
                ],
                extra: null,
                u_avatar: null,
                platform: Platform.Instagram,
            } as any,
            {
                taskId: 'test-text-card',
                render_type: 'text-card',
                mediaConfig: {
                    type: 'no-storage',
                    use: {
                        tool: MediaToolEnum.DEFAULT,
                    },
                },
            },
        )

        expect(result.text).toContain('短文标题')
        expect(result.cardMediaFiles).toHaveLength(1)
        expect(result.mediaFiles).toHaveLength(2)
        expect(result.mediaFiles[1]?.path).toBe(result.cardMediaFiles[0]!.path)

        service.cleanup(result.mediaFiles)
    })

    test('website blog card text shows feed, author, title, attribution, and link without body', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 12,
                a_id: 'web-text-card-long',
                u_id: '22/7:official-blog',
                username: '三雲遥加',
                created_at: 1710000000,
                content: `【心象風景。】\n\n${'很长的正文'.repeat(260)}`,
                translation: `【心象风景。】\n\n${'很长的译文'.repeat(260)}`,
                translated_by: 'processor',
                url: 'https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/452591',
                type: 'article',
                ref: null,
                has_media: false,
                media: [],
                extra: {
                    extra_type: 'website_meta',
                    data: {
                        site: '22/7',
                        feed: 'official-blog',
                        member: '三雲遥加',
                        title: '心象風景。',
                        time_source: 'crawl_observed',
                    },
                },
                u_avatar: null,
                platform: Platform.Website,
            } as any,
            {
                taskId: 'test-text-card-long',
                render_type: 'text-card',
            },
        )

        expect(result.text).toContain('【22/7 博客｜三雲遥加】心象風景。')
        expect(result.text).toContain('22/7官网 博客 抓取于')
        expect(result.text).toContain('https://nanabunnonijyuuni-mobile.com/s/n110/diary/detail/452591')
        expect(result.text).not.toContain('很长的正文')
        expect(result.text).not.toContain('很长的译文')
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('keeps long message-pack text instead of collapsing it to a headline', async () => {
        const service = new RenderService()
        const body = Array.from(
            { length: 18 },
            (_, index) => `【${index + 1}】\n打包正文 ${index + 1} ${'内容'.repeat(24)}`,
        ).join('\n\n')
        const result = await service.process(
            {
                id: -16,
                a_id: 'summary-card-long-pack',
                u_id: 'message_pack',
                username: '聚合',
                created_at: 1710000000,
                content: `聚合 18条\n\n${body}`,
                translation: null,
                translated_by: null,
                url: 'https://x.com/member/status/source',
                type: 'message_pack',
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-message-pack-long-card',
                render_type: 'text-card',
            },
        )

        expect(result.text.length).toBeGreaterThan(1000)
        expect(result.text).toContain('打包正文 18')
        expect(result.text).not.toBe('聚合 18条')
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('renders message-pack item media inside the card', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: -17,
                a_id: 'summary-card-item-media',
                u_id: 'message_pack',
                username: '聚合',
                created_at: 1710000000,
                content: '聚合 1条 / 23:20-23:20',
                translation: null,
                translated_by: null,
                url: 'https://x.com/member/status/source',
                type: 'message_pack',
                ref: null,
                has_media: true,
                media: [{ type: 'photo', url: SAMPLE_PROGRESSIVE_JPEG_DATA_URL }],
                extra: {
                    extra_type: 'message_pack_meta',
                    data: {
                        total: 1,
                        range: '1条 / 23:20-23:20',
                        groups: [
                            {
                                title: '消息串 1条 / 23:20-23:20',
                                items: [
                                    {
                                        index: 1,
                                        text: '@media_member 2320⁹ 推特发帖',
                                        mediaLabel: '#1 图集',
                                        media: [{ type: 'photo', url: SAMPLE_PROGRESSIVE_JPEG_DATA_URL }],
                                    },
                                ],
                            },
                        ],
                    },
                } as any,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-message-pack-item-media-card',
                render_type: 'text-card',
            },
        )

        expect(result.cardMediaFiles).toHaveLength(1)
        const cardBuffer = readFileSync(result.cardMediaFiles[0]!.path)
        const size = readPngSize(cardBuffer)
        const pixels = decodePngPixels(cardBuffer)
        const saturatedPixels = pixels.filter(([r, g, b, a]) => a > 0 && Math.max(r, g, b) - Math.min(r, g, b) > 60)
        expect(size.height).toBeGreaterThan(900)
        expect(saturatedPixels.length).toBeGreaterThan(10000)

        service.cleanup(result.mediaFiles)
    })

    test('renders a card when text starts with emoji', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 13,
                a_id: 'emoji-leading-card',
                u_id: 'sally_amaki',
                username: '天城サリー',
                created_at: 1710000000,
                content: '💙お知らせです\n\nナナニジのライブがあります',
                translation: null,
                translated_by: null,
                url: 'https://x.com/sally/status/emoji',
                type: 'tweet',
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-emoji-leading-card',
                render_type: 'text-card',
            },
        )

        expect(result.text).toContain('💙お知らせです')
        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('renders decorative fallback glyphs in text cards', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 16,
                a_id: 'decorative-fallback-card',
                u_id: 'decorative_test',
                username: '໒꒱· ﾟ',
                created_at: 1710000000,
                content: '໒꒱· ﾟ ⌁ ⟡ ✦ ♡ ᜊ ᓚᘏᗢ',
                translation: null,
                translated_by: null,
                url: 'https://x.com/decorative/status/fallback',
                type: 'tweet',
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-decorative-fallback-card',
                render_type: 'text-card',
            },
        )

        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })

    test('renders rino_mochizuki decorative selector-heavy text cards', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 17,
                a_id: 'rino-selector-heavy-card',
                u_id: 'rino_mochizuki',
                username: '♡望月りの♡【22/7】໒꒱· ﾟ',
                created_at: 1778632285,
                content: 'おはりのち︎︎︎︎❤︎\n\nレトロな喫茶店って良いよね☕*°\n୨୧ #エスターバニー ちゃんと🐇⸒⸒ ',
                translation: null,
                translated_by: null,
                url: 'https://x.com/rino_mochizuki/status/2054358821003550783',
                type: 'tweet',
                ref: null,
                has_media: false,
                media: [],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-rino-selector-heavy-card',
                render_type: 'text-card',
            },
        )

        expect(result.cardMediaFiles).toHaveLength(1)

        service.cleanup(result.mediaFiles)
    })
})

describe('RenderService media deduplication', () => {
    const originalCheckExist = DB.MediaHash.checkExist
    const originalSave = DB.MediaHash.save

    function buildMediaArticle(a_id: string) {
        return {
            id: 100,
            a_id,
            u_id: 'nananijigram22_7',
            username: '22/7',
            created_at: 1710000000,
            content: null,
            translation: null,
            translated_by: null,
            url: `https://www.instagram.com/stories/${a_id}/`,
            type: 'story',
            ref: null,
            has_media: true,
            media: [
                {
                    type: 'photo' as const,
                    url: SAMPLE_PNG_DATA_URL,
                },
            ],
            extra: null,
            u_avatar: null,
            platform: Platform.Instagram,
        }
    }

    test('keeps media for repeated processing of the same article id', async () => {
        const hashStore = new Map<string, { platform: string; hash: string; a_id: string }>()
        DB.MediaHash.checkExist = async (platform: string, hash: string) => hashStore.get(`${platform}:${hash}`) as any
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            const value = { platform, hash, a_id }
            hashStore.set(`${platform}:${hash}`, value)
            return value as any
        }

        const service = new RenderService()
        const article = buildMediaArticle('story-same')
        const config = {
            taskId: 'test-story-same',
            render_type: 'text-compact',
            mediaConfig: {
                type: 'no-storage' as const,
                use: {
                    tool: MediaToolEnum.DEFAULT,
                },
            },
            deduplication: true,
        }

        const first = await service.process(article as any, config)
        const second = await service.process(article as any, { ...config, taskId: 'test-story-same-2' })

        expect(first.mediaFiles).toHaveLength(1)
        expect(second.mediaFiles).toHaveLength(1)

        service.cleanup([...first.mediaFiles, ...second.mediaFiles])
        DB.MediaHash.checkExist = originalCheckExist
        DB.MediaHash.save = originalSave
    })

    test('still skips media reused by a different article id', async () => {
        const hashStore = new Map<string, { platform: string; hash: string; a_id: string }>()
        DB.MediaHash.checkExist = async (platform: string, hash: string) => hashStore.get(`${platform}:${hash}`) as any
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            const value = { platform, hash, a_id }
            hashStore.set(`${platform}:${hash}`, value)
            return value as any
        }

        const service = new RenderService()
        const config = {
            taskId: 'test-story-cross',
            render_type: 'text-compact',
            mediaConfig: {
                type: 'no-storage' as const,
                use: {
                    tool: MediaToolEnum.DEFAULT,
                },
            },
            deduplication: true,
        }

        const first = await service.process(buildMediaArticle('story-a') as any, config)
        const second = await service.process(buildMediaArticle('story-b') as any, {
            ...config,
            taskId: 'test-story-cross-2',
        })

        expect(first.mediaFiles).toHaveLength(1)
        expect(second.mediaFiles).toHaveLength(0)
        expect(second.shouldSkipSend).toBe(true)
        expect(second.skipReason).toContain('Duplicate media hash matched')

        service.cleanup(first.mediaFiles)
        DB.MediaHash.checkExist = originalCheckExist
        DB.MediaHash.save = originalSave
    })

    test('keeps reused media for a fresh tweet even when the same image was posted before', async () => {
        const hashStore = new Map<string, { platform: string; hash: string; a_id: string }>()
        DB.MediaHash.checkExist = async (platform: string, hash: string) => hashStore.get(`${platform}:${hash}`) as any
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            const value = { platform, hash, a_id }
            hashStore.set(`${platform}:${hash}`, value)
            return value as any
        }

        const service = new RenderService()
        const buildTweet = (a_id: string) => ({
            id: 200,
            a_id,
            u_id: '227_staff',
            username: '22/7',
            created_at: 1710000000,
            content: '🎪北海道リリースイベント開催決定！',
            translation: null,
            translated_by: null,
            url: `https://x.com/227_staff/status/${a_id}`,
            type: 'tweet',
            ref: null,
            has_media: true,
            media: [{ type: 'photo' as const, url: SAMPLE_PNG_DATA_URL }],
            extra: null,
            u_avatar: null,
            platform: Platform.X,
        })
        const config = {
            taskId: 'test-tweet-reuse',
            render_type: 'text-compact',
            mediaConfig: {
                type: 'no-storage' as const,
                use: { tool: MediaToolEnum.DEFAULT },
            },
            deduplication: true,
        }

        const first = await service.process(buildTweet('tweet-a') as any, config)
        const second = await service.process(buildTweet('tweet-b') as any, {
            ...config,
            taskId: 'test-tweet-reuse-2',
        })

        expect(first.mediaFiles).toHaveLength(1)
        expect(second.mediaFiles).toHaveLength(1)
        expect(second.shouldSkipSend).toBe(false)

        service.cleanup(first.mediaFiles)
        service.cleanup(second.mediaFiles)
        DB.MediaHash.checkExist = originalCheckExist
        DB.MediaHash.save = originalSave
    })

    test('downgrades silent still Instagram story videos to photo media', async () => {
        const service = new RenderService()
        const tempDir = mkdtempSync(path.join(os.tmpdir(), 'render-static-ig-video-'))
        const stillPath = path.join(tempDir, 'still.png')
        const sourceVideoPath = path.join(tempDir, 'source.mp4')
        writeFileSync(stillPath, Buffer.from(SAMPLE_PNG_DATA_URL.split(',')[1] || '', 'base64'))
        execFileSync(
            process.env.FFMPEG_PATH || 'ffmpeg',
            [
                '-y',
                '-v',
                'error',
                '-f',
                'lavfi',
                '-i',
                'color=c=black:s=16x16:r=1:d=1',
                '-frames:v',
                '1',
                '-pix_fmt',
                'yuv420p',
                sourceVideoPath,
            ],
            { stdio: 'ignore', timeout: 10_000 },
        )
        const sourceVideoDataUrl = `data:video/mp4;base64,${readFileSync(sourceVideoPath).toString('base64')}`
        ;(service as any).shouldTreatVideoAsStaticImage = (
            article: { platform: Platform; type: string },
            _videoPath: string,
            mediaType: string,
        ) => article.platform === Platform.Instagram && article.type === 'story' && mediaType === 'video'
        ;(service as any).extractStillVideoPhoto = () => ({
            path: stillPath,
            hash: 'still-photo-hash',
            media_type: 'photo',
            size_bytes: readFileSync(stillPath).length,
        })

        try {
            const result = await service.process(
                {
                    ...buildMediaArticle('ig-static-video-story'),
                    media: [
                        {
                            type: 'video' as const,
                            url: sourceVideoDataUrl,
                        },
                    ],
                } as any,
                {
                    taskId: 'test-static-ig-video-story',
                    render_type: 'text-compact',
                    mediaConfig: {
                        type: 'no-storage' as const,
                        use: {
                            tool: MediaToolEnum.DEFAULT,
                        },
                    },
                    deduplication: false,
                },
            )

            expect(result.mediaFiles).toHaveLength(1)
            expect(result.mediaFiles[0]?.media_type).toBe('photo')
            expect(result.mediaFiles.some((item) => item.media_type === 'video')).toBeFalse()
            expect(result.originalMediaFiles[0]?.content_hash).toBe('still-photo-hash')

            service.cleanup(result.mediaFiles)
        } finally {
            rmSync(tempDir, { recursive: true, force: true })
        }
    })

    test('limits static-video downgrade checks to Instagram story-like videos', () => {
        const service = new RenderService()
        const storyArticle = buildMediaArticle('ig-story-candidate')

        expect((service as any).isInstagramStillVideoCandidate(storyArticle, 'video')).toBeTrue()
        expect((service as any).isInstagramStillVideoCandidate(storyArticle, 'photo')).toBeFalse()
        expect(
            (service as any).isInstagramStillVideoCandidate(
                {
                    ...storyArticle,
                    type: 'post',
                    url: 'https://www.instagram.com/p/abc123/',
                },
                'video',
            ),
        ).toBeFalse()
        expect(
            (service as any).isInstagramStillVideoCandidate(
                {
                    ...storyArticle,
                    platform: Platform.TikTok,
                },
                'video',
            ),
        ).toBeFalse()
        expect(
            (service as any).isInstagramStillVideoCandidate(
                {
                    ...storyArticle,
                    type: 'post',
                    url: 'https://www.instagram.com/stories/member/123/',
                },
                'video',
            ),
        ).toBeTrue()
    })

    test('requires both silent audio and static frames before video downgrade', () => {
        const service = new RenderService()
        const article = buildMediaArticle('ig-silent-still-story')

        ;(service as any).isVideoSilent = () => false
        ;(service as any).isVideoCompletelyStill = () => true
        expect((service as any).shouldTreatVideoAsStaticImage(article, '/tmp/story.mp4', 'video')).toBeFalse()
        ;(service as any).isVideoSilent = () => true
        ;(service as any).isVideoCompletelyStill = () => false
        expect((service as any).shouldTreatVideoAsStaticImage(article, '/tmp/story.mp4', 'video')).toBeFalse()
        ;(service as any).isVideoSilent = () => true
        ;(service as any).isVideoCompletelyStill = () => true
        expect((service as any).shouldTreatVideoAsStaticImage(article, '/tmp/story.mp4', 'video')).toBeTrue()
    })

    test('does not skip a quoted root article when only referenced media is duplicate', async () => {
        const hashStore = new Map<string, { platform: string; hash: string; a_id: string }>()
        DB.MediaHash.checkExist = async (platform: string, hash: string) => hashStore.get(`${platform}:${hash}`) as any
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            const value = { platform, hash, a_id }
            hashStore.set(`${platform}:${hash}`, value)
            return value as any
        }

        const service = new RenderService()
        const config = {
            taskId: 'test-quoted-root-ref-duplicate',
            render_type: 'text-compact',
            mediaConfig: {
                type: 'no-storage' as const,
                use: {
                    tool: MediaToolEnum.DEFAULT,
                },
            },
            deduplication: true,
        }

        const previous = await service.process(buildMediaArticle('ig-ref-original') as any, config)
        const rootArticle = {
            id: 101,
            a_id: 'x-quote-with-own-photo',
            u_id: 'alice__kurosaki',
            username: '黒崎ありす【22/7】',
            created_at: 1710000300,
            content: 'quote text with its own photos',
            translation: null,
            translated_by: null,
            url: 'https://x.com/alice__kurosaki/status/x-quote-with-own-photo',
            type: 'quoted',
            has_media: true,
            media: [
                {
                    type: 'photo' as const,
                    url: SAMPLE_PROGRESSIVE_JPEG_DATA_URL,
                },
            ],
            ref: {
                ...buildMediaArticle('ig-ref-repost'),
                id: 102,
            },
            extra: null,
            u_avatar: null,
            platform: Platform.X,
        }

        const quoted = await service.process(rootArticle as any, {
            ...config,
            taskId: 'test-quoted-root-ref-duplicate-2',
        })

        expect(previous.mediaFiles).toHaveLength(1)
        expect(quoted.mediaFiles).toHaveLength(1)
        expect(quoted.mediaFiles[0]?.sourceArticleId).toBe('x-quote-with-own-photo')
        expect(quoted.shouldSkipSend).toBeFalsy()
        expect(quoted.skipReason).toBeUndefined()

        service.cleanup([...previous.mediaFiles, ...quoted.mediaFiles])
        DB.MediaHash.checkExist = originalCheckExist
        DB.MediaHash.save = originalSave
    })

    test('non-live send modes do not mutate media dedup state or suppress media', async () => {
        const originalMode = process.env.IDOL_BBQ_OUTBOUND_SEND_MODE
        const calls = {
            checkExist: 0,
            save: 0,
        }
        DB.MediaHash.checkExist = async () => {
            calls.checkExist += 1
            return null
        }
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            calls.save += 1
            return { platform, hash, a_id } as any
        }

        try {
            for (const sendMode of ['blocked', 'capture']) {
                process.env.IDOL_BBQ_OUTBOUND_SEND_MODE = sendMode
                calls.checkExist = 0
                calls.save = 0
                const service = new RenderService()
                const config = {
                    taskId: `test-story-${sendMode}`,
                    render_type: 'text-compact',
                    mediaConfig: {
                        type: 'no-storage' as const,
                        use: {
                            tool: MediaToolEnum.DEFAULT,
                        },
                    },
                    deduplication: true,
                }

                const first = await service.process(buildMediaArticle(`story-${sendMode}-a`) as any, config)
                const second = await service.process(buildMediaArticle(`story-${sendMode}-b`) as any, {
                    ...config,
                    taskId: `test-story-${sendMode}-2`,
                })

                expect(first.mediaFiles).toHaveLength(1)
                expect(second.mediaFiles).toHaveLength(1)
                expect(second.shouldSkipSend).toBeFalsy()
                expect(calls).toEqual({ checkExist: 0, save: 0 })

                service.cleanup([...first.mediaFiles, ...second.mediaFiles])
            }
        } finally {
            DB.MediaHash.checkExist = originalCheckExist
            DB.MediaHash.save = originalSave
            if (originalMode === undefined) {
                delete process.env.IDOL_BBQ_OUTBOUND_SEND_MODE
            } else {
                process.env.IDOL_BBQ_OUTBOUND_SEND_MODE = originalMode
            }
        }
    })

    test('skips the whole article when an exact image was already sent from another platform', async () => {
        const hashStore = new Map<string, { platform: string; hash: string; a_id: string }>()
        DB.MediaHash.checkExist = async (platform: string, hash: string) => hashStore.get(`${platform}:${hash}`) as any
        DB.MediaHash.save = async (platform: string, hash: string, a_id: string = '') => {
            const value = { platform, hash, a_id }
            hashStore.set(`${platform}:${hash}`, value)
            return value as any
        }

        const service = new RenderService()
        const config = {
            taskId: 'test-cross-platform-photo',
            render_type: 'text-compact',
            mediaConfig: {
                type: 'no-storage' as const,
                use: {
                    tool: MediaToolEnum.DEFAULT,
                },
            },
            deduplication: true,
        }

        const first = await service.process(buildMediaArticle('ig-photo-a') as any, config)
        const second = await service.process(
            {
                ...buildMediaArticle('website-photo-b'),
                platform: Platform.Website,
                type: 'article',
                u_id: '22/7:photo',
                username: '22/7 Photo',
                url: 'https://nanabunnonijyuuni-mobile.com/s/n110/gallery/detail/1',
            } as any,
            {
                ...config,
                taskId: 'test-cross-platform-photo-2',
            },
        )

        expect(first.mediaFiles).toHaveLength(1)
        expect(second.mediaFiles).toHaveLength(0)
        expect(second.shouldSkipSend).toBe(true)
        expect(second.skipReason).toContain('Cross-platform exact media duplicate matched')

        service.cleanup(first.mediaFiles)
        DB.MediaHash.checkExist = originalCheckExist
        DB.MediaHash.save = originalSave
    })

    test('does not duplicate media when extra.media mirrors the primary media list', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 200,
                a_id: 'website-photo-album',
                u_id: '22/7:photo',
                username: '22/7 Photo',
                created_at: 1710000000,
                content: '【春のかおり】\n\n【北原実咲】\n窓開けてみんなでお昼寝♪',
                translation: undefined,
                translated_by: undefined,
                url: 'https://nanabunnonijyuuni-mobile.com/s/n110/gallery?ct=photoga',
                type: 'article' as any,
                ref: null,
                has_media: true,
                media: [
                    {
                        type: 'photo' as const,
                        url: SAMPLE_PNG_DATA_URL,
                    },
                ],
                extra: {
                    data: {
                        site: '22/7',
                        host: 'nanabunnonijyuuni-mobile.com',
                        feed: 'photo',
                    },
                    media: [
                        {
                            type: 'photo' as const,
                            url: SAMPLE_PNG_DATA_URL,
                        },
                    ],
                    extra_type: 'website_meta',
                },
                u_avatar: null,
                platform: Platform.Website,
            } as any,
            {
                taskId: 'test-website-photo-no-dup',
                render_type: 'text-compact',
                mediaConfig: {
                    type: 'no-storage' as const,
                    use: {
                        tool: MediaToolEnum.DEFAULT,
                    },
                },
            },
        )

        expect(result.mediaFiles).toHaveLength(1)
        service.cleanup(result.mediaFiles)
    })

    test('keeps source article metadata on downloaded media across ref chains', async () => {
        const service = new RenderService()
        const result = await service.process(
            {
                id: 300,
                a_id: 'root-post',
                u_id: 'member_a',
                username: 'Member A',
                created_at: 1710000000,
                content: 'root body',
                translation: undefined,
                translated_by: undefined,
                url: 'https://x.com/member_a/status/root-post',
                type: 'tweet' as any,
                ref: {
                    id: 301,
                    a_id: 'ref-post',
                    u_id: 'outsider_user',
                    username: 'Outsider',
                    created_at: 1710000001,
                    content: 'ref body',
                    translation: null,
                    translated_by: null,
                    url: 'https://x.com/outsider_user/status/ref-post',
                    type: 'tweet',
                    ref: null,
                    has_media: true,
                    media: [
                        {
                            type: 'photo' as const,
                            url: SAMPLE_PNG_DATA_URL,
                        },
                    ],
                    extra: null,
                    u_avatar: null,
                    platform: Platform.X,
                } as any,
                has_media: true,
                media: [
                    {
                        type: 'photo' as const,
                        url: SAMPLE_PNG_DATA_URL,
                    },
                ],
                extra: null,
                u_avatar: null,
                platform: Platform.X,
            } as any,
            {
                taskId: 'test-source-metadata',
                render_type: 'text-compact',
                mediaConfig: {
                    type: 'no-storage' as const,
                    use: {
                        tool: MediaToolEnum.DEFAULT,
                    },
                },
                deduplication: false,
            },
        )

        expect(result.originalMediaFiles.map((item) => item.sourceArticleId)).toEqual(['root-post', 'ref-post'])
        expect(result.originalMediaFiles.map((item) => item.sourceUserId)).toEqual(['member_a', 'outsider_user'])
        service.cleanup(result.mediaFiles)
    })
})

describe('RenderService img-tag ordering', () => {
    test('prepends the rendered card before original media files', async () => {
        const service = new RenderService()
        const pngBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9s1OtS8AAAAASUVORK5CYII='
        ;(service as any).ArticleConverter = {
            articleToImg: async () => Buffer.from(pngBase64, 'base64'),
        }

        const result = await service.process(
            {
                id: 300,
                a_id: 'website-photo-1',
                u_id: '22/7:photo',
                username: '22/7 Photo',
                created_at: 1710000000,
                content: '【春のかおり】\n\n【北原実咲】\n窓開けてみんなでお昼寝♪',
                translation: undefined,
                translated_by: undefined,
                url: 'https://nanabunnonijyuuni-mobile.com/s/n110/gallery?ct=photoga',
                type: 'article' as any,
                ref: null,
                has_media: true,
                media: [
                    {
                        type: 'photo' as const,
                        url: `data:image/png;base64,${pngBase64}`,
                    },
                ],
                extra: {
                    data: {
                        site: '22/7',
                        host: 'nanabunnonijyuuni-mobile.com',
                        feed: 'photo',
                    },
                    extra_type: 'website_meta',
                },
                u_avatar: null,
                platform: Platform.Website,
            } as any,
            {
                taskId: 'test-img-tag-order',
                render_type: 'img-tag',
                mediaConfig: {
                    type: 'no-storage' as const,
                    use: {
                        tool: MediaToolEnum.DEFAULT,
                    },
                },
            },
        )

        expect(result.text).toBe('Website 22/7 Photo')
        expect(result.text).not.toContain('【22/7 PHOTO📷】')
        expect(result.text).not.toContain('窓開けてみんなでお昼寝')
        expect(result.mediaFiles).toHaveLength(2)
        expect(result.cardMediaFiles).toHaveLength(1)
        expect(result.originalMediaFiles).toHaveLength(1)
        expect(result.mediaFiles[0]?.path).toContain('rendered.png')
        expect(result.mediaFiles[1]?.path).not.toContain('rendered.png')

        service.cleanup(result.mediaFiles)
    })
})

test('RenderService reuses a cached render for identical article+features input', async () => {
    const service = new RenderService()
    const sourcePath = mkdtempSync(path.join(os.tmpdir(), 'render-cache-'))

    const article: any = {
        platform: 1,
        a_id: 'cache-article',
        u_id: 'member',
        username: 'member',
        created_at: 1786500000,
        content: 'cache me',
        translation: '缓存我',
        url: 'https://x.com/member/status/cache-article',
        type: 'tweet',
        ref: null,
        has_media: false,
        media: [],
        extra: null,
        u_avatar: null,
    }
    const config: any = { taskId: 'render-cache-test', render_type: 'text-card' }
    const originalRender = (service as any).ArticleConverter.articleToImg
    let renderCalls = 0
    ;(service as any).ArticleConverter.articleToImg = async () => {
        renderCalls += 1
        return Buffer.from(`png-${Math.random()}`)
    }
    ;(service as any).mediaFileDimensions = () => ({ width: 100, height: 100 })

    try {
        const first = await (service as any).process(article, config)
        const second = await (service as any).process(article, config)

        expect(renderCalls).toBe(1)
        expect(first.cardMediaFiles[0]?.path).toBeTruthy()
        expect(second.cardMediaFiles[0]?.path).toBeTruthy()
        const firstBytes = readFileSync(first.cardMediaFiles[0]!.path)
        const secondBytes = readFileSync(second.cardMediaFiles[0]!.path)
        expect(Buffer.compare(firstBytes, secondBytes)).toBe(0)
        service.cleanup(first.mediaFiles)
        service.cleanup(second.mediaFiles)
    } finally {
        ;(service as any).ArticleConverter.articleToImg = originalRender
        rmSync(sourcePath, { recursive: true, force: true })
    }
})

test('RenderService builds TikTok CDN cookie headers from the configured Netscape jar', () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), 'idol-bbq-render-cookies-'))
    try {
        const cookieFile = path.join(dir, 'tcookies.txt')
        const now = Math.floor(Date.now() / 1000)
        writeFileSync(
            cookieFile,
            [
                '# Netscape HTTP Cookie File',
                '.tiktok.com\tTRUE\t/\tTRUE\t' + (now + 3600) + '\tttwid\twid-value',
                '.tiktok.com\tTRUE\t/\tTRUE\t' + (now + 3600) + '\tsessionid\tsession-value',
                '.tiktok.com\tTRUE\t/\tTRUE\t' + (now + 3600) + '\tmsToken\tdomain-ms-token',
                'www.tiktok.com\tFALSE\t/\tTRUE\t' + (now + 3600) + '\tmsToken\twww-ms-token',
                '.tiktok.com\tTRUE\t/\tTRUE\t' + (now - 3600) + '\texpired_key\texpired-value',
                '.unrelated.com\tTRUE\t/\tTRUE\t9999999999\tsecret\toff-domain',
            ].join('\n'),
            'utf8',
        )
        const service = new RenderService()
        const cdnHeader = (service as any).resolveCookieHeaderForUrl(
            'https://v16-webapp-prime.tiktok.com/video/tos/x/?a=1988',
            cookieFile,
        )
        expect(cdnHeader).toContain('ttwid=wid-value')
        expect(cdnHeader).toContain('sessionid=session-value')
        expect(cdnHeader).toContain('msToken=domain-ms-token')
        expect(cdnHeader).not.toContain('www-ms-token')
        expect(cdnHeader).not.toContain('expired-value')
        expect(cdnHeader).not.toContain('off-domain')

        const wwwHeader = (service as any).resolveCookieHeaderForUrl(
            'https://www.tiktok.com/@mao_asaoka/video/123',
            cookieFile,
        )
        expect(wwwHeader).toContain('msToken=www-ms-token')
        expect(wwwHeader).not.toContain('msToken=domain-ms-token')
    } finally {
        rmSync(dir, { recursive: true, force: true })
    }
})

// ---------------------------------------------------------------------------
// Instagram media URL lifecycle (intel §3): oe expiry pre-check, candidate
// fallback chain, normalized failure-cache keys
// ---------------------------------------------------------------------------

describe('RenderService Instagram media URL handling', () => {
    test('failure cache keys are normalized: rotated signatures share one memory', () => {
        const service = new RenderService()
        const error404 = new Error('Failed to download file: 404 Not Found')
        // First signed URL fails permanently.
        ;(service as any).cacheMediaDownloadFailure(
            'https://scontent.cdninstagram.com/v/t51/a.jpg?oe=64F00000&oh=SIG1&_nc_ht=cdn',
            error404,
        )
        // The same image behind a rotated signature must be recognized as
        // already-failed (raw-URL keys would miss and re-burn the request).
        expect(
            (service as any).isMediaDownloadCachedFailed(
                'https://scontent.cdninstagram.com/v/t51/a.jpg?oe=64F00001&oh=SIG2&_nc_ht=cdn',
            ),
        ).toBe(true)
        // A different image is not poisoned.
        expect(
            (service as any).isMediaDownloadCachedFailed(
                'https://scontent.cdninstagram.com/v/t51/b.jpg?oe=64F00000&oh=SIG3',
            ),
        ).toBe(false)
        // 5xx never enters the failure cache.
        ;(service as any).cacheMediaDownloadFailure(
            'https://scontent.cdninstagram.com/v/t51/c.jpg?oe=64F00000',
            new Error('Failed to download file: 503 Unavailable'),
        )
        expect((service as any).isMediaDownloadCachedFailed('https://scontent.cdninstagram.com/v/t51/c.jpg')).toBe(false)
    })

    test('oe-expired primary URL is skipped in favor of an unexpired fallback candidate', async () => {
        const requestedPaths: Array<string> = []
        const server = Bun.serve({
            port: 0,
            fetch(request) {
                const { pathname } = new URL(request.url)
                requestedPaths.push(pathname)
                if (pathname.endsWith('/expired-primary.jpg')) {
                    return new Response('should not be requested', { status: 404 })
                }
                if (pathname.endsWith('/fallback.jpg')) {
                    return new Response(
                        Buffer.from(
                            // 1x1 PNG
                            Buffer.from(
                                'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9s1OtS8AAAAASUVORK5CYII=',
                                'base64',
                            ),
                        ),
                        { headers: { 'content-type': 'image/png' } },
                    )
                }
                return new Response('not found', { status: 404 })
            },
        })
        try {
            const service = new RenderService()
            const pastHex = Math.floor(Date.now() / 1000 - 3600).toString(16)
            const result = await service.process(
                {
                    id: 1,
                    a_id: 'OEEXPIRED1',
                    u_id: 'ig_user',
                    username: 'IG User',
                    created_at: 1773845200,
                    content: 'primary already expired',
                    translation: undefined,
                    translated_by: undefined,
                    url: 'https://www.instagram.com/p/OEEXPIRED1/',
                    type: 'post' as any,
                    ref: null,
                    has_media: true,
                    media: [
                        {
                            type: 'photo' as const,
                            url: `http://localhost:${server.port}/expired-primary.jpg?oe=${pastHex}`,
                            fallback_urls: [`http://localhost:${server.port}/fallback.jpg`],
                        },
                    ],
                    extra: null,
                    u_avatar: null,
                    platform: Platform.Instagram,
                } as any,
                {
                    taskId: 'test-oe-expired',
                    mediaConfig: { type: 'no-storage', use: { tool: MediaToolEnum.DEFAULT } },
                },
            )

            // The dead primary was never requested (oe pre-check saved a
            // guaranteed-failed roundtrip); the fallback served the file.
            expect(requestedPaths.some((p) => p.endsWith('/expired-primary.jpg'))).toBe(false)
            expect(requestedPaths.some((p) => p.endsWith('/fallback.jpg'))).toBe(true)
            expect(result.mediaFiles.length).toBe(1)
        } finally {
            server.stop(true)
        }
    })

    test('4xx on the primary URL falls through to the fallback chain in order', async () => {
        const requestedPaths: Array<string> = []
        const server = Bun.serve({
            port: 0,
            fetch(request) {
                const { pathname } = new URL(request.url)
                requestedPaths.push(pathname)
                if (pathname.endsWith('/primary-403.jpg') || pathname.endsWith('/mid-403.jpg')) {
                    return new Response('forbidden', { status: 403 })
                }
                if (pathname.endsWith('/ok.jpg')) {
                    return new Response(
                        Buffer.from(
                            Buffer.from(
                                'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9s1OtS8AAAAASUVORK5CYII=',
                                'base64',
                            ),
                        ),
                        { headers: { 'content-type': 'image/png' } },
                    )
                }
                return new Response('not found', { status: 404 })
            },
        })
        try {
            const service = new RenderService()
            const result = await service.process(
                {
                    id: 2,
                    a_id: 'FALLCHAIN1',
                    u_id: 'ig_user',
                    username: 'IG User',
                    created_at: 1773845200,
                    content: 'chain test',
                    translation: undefined,
                    translated_by: undefined,
                    url: 'https://www.instagram.com/p/FALLCHAIN1/',
                    type: 'post' as any,
                    ref: null,
                    has_media: true,
                    media: [
                        {
                            type: 'photo' as const,
                            url: `http://localhost:${server.port}/primary-403.jpg`,
                            fallback_urls: [
                                `http://localhost:${server.port}/mid-403.jpg`,
                                `http://localhost:${server.port}/ok.jpg`,
                            ],
                        },
                    ],
                    extra: null,
                    u_avatar: null,
                    platform: Platform.Instagram,
                } as any,
                {
                    taskId: 'test-fallback-chain',
                    mediaConfig: { type: 'no-storage', use: { tool: MediaToolEnum.DEFAULT } },
                },
            )

            // Tried in order: primary → first fallback (403) → second fallback (ok).
            expect(requestedPaths.map((p) => p.split('/').pop())).toEqual([
                'primary-403.jpg',
                'mid-403.jpg',
                'ok.jpg',
            ])
            expect(result.mediaFiles.length).toBe(1)
        } finally {
            server.stop(true)
        }
    })

    test('every candidate expired → media item skipped without any request', async () => {
        const requestedPaths: Array<string> = []
        const server = Bun.serve({
            port: 0,
            fetch(request) {
                requestedPaths.push(new URL(request.url).pathname)
                return new Response('nope', { status: 404 })
            },
        })
        try {
            const service = new RenderService()
            const pastHex = Math.floor(Date.now() / 1000 - 60).toString(16)
            const result = await service.process(
                {
                    id: 3,
                    a_id: 'ALLDEAD1',
                    u_id: 'ig_user',
                    username: 'IG User',
                    created_at: 1773845200,
                    content: 'all dead',
                    translation: undefined,
                    translated_by: undefined,
                    url: 'https://www.instagram.com/p/ALLDEAD1/',
                    type: 'post' as any,
                    ref: null,
                    has_media: true,
                    media: [
                        {
                            type: 'photo' as const,
                            url: `http://localhost:${server.port}/dead1.jpg?oe=${pastHex}`,
                            fallback_urls: [`http://localhost:${server.port}/dead2.jpg?oe=${pastHex}`],
                        },
                    ],
                    extra: null,
                    u_avatar: null,
                    platform: Platform.Instagram,
                } as any,
                {
                    taskId: 'test-all-expired',
                    mediaConfig: { type: 'no-storage', use: { tool: MediaToolEnum.DEFAULT } },
                },
            )

            expect(requestedPaths).toEqual([])
            expect(result.mediaFiles).toEqual([])
        } finally {
            server.stop(true)
        }
    })
})

test('img-tag text keeps the official account body in the message, not only in the card', () => {
    const service = new RenderService()
    const base = {
        a_id: '2106301993421787396',
        platform: Platform.X,
        username: '22/7(ナナブンノニジュウニ)',
        created_at: 1790824065,
        type: 'tweet',
        content: '正文在这里',
        translation: '',
        ref: null,
        media: [],
    } as unknown as Article

    // 官推(227_staff): 正文必须在文本里
    const official = (service as any).resolveImgTagText({ ...base, u_id: '227_staff' }, {})
    expect(official).toContain('正文在这里')
    expect(official).toContain('推特发帖')

    // 成员: 保持身份行（卡片承载正文）
    const member = (service as any).resolveImgTagText({ ...base, u_id: 'minami__iori', username: '南伊織【22/7】' }, {})
    expect(member).not.toContain('正文在这里')
    expect(member).toBe('南伊織【22/7】 1207ʲᵖ(10.01) 推特发帖')

    // Website: 保持平台标签行
    const site = (service as any).resolveImgTagText({ ...base, platform: Platform.Website, u_id: '22/7:official-news', username: '22/7 Official News' }, {})
    expect(site).toBe('Website 22/7 Official News')
})

test('RenderService mediaReadCache enforces entry/byte bounds and TTL', () => {
    const service = new RenderService()
    const tempDir = mkdtempSync(path.join(os.tmpdir(), 'render-media-cache-test-'))
    // Valid minimal 1x1 PNG header so ensureSatoriCompatibleImage keeps the file as-is.
    const pngBytes = Buffer.from(
        '89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000a49444154789c63000100000500010d0a2db40000000049454e44ae426082',
        'hex',
    )
    try {
        for (let i = 0; i < 40; i += 1) {
            const file = path.join(tempDir, `img-${i}.png`)
            writeFileSync(file, pngBytes)
            const entry = (service as any).readMediaFileOnce(file)
            expect(entry?.dimensions).toEqual({ width: 1, height: 1 })
        }
        expect((service as any).mediaReadCache.size).toBeLessThanOrEqual(32)
        expect((service as any).mediaReadCacheBytes).toBeGreaterThan(0)
        expect((service as any).mediaReadCacheBytes).toBeLessThanOrEqual(32 * 1024 * 1024)

        // Backdate all entries past TTL; next read must prune stale entries.
        for (const cached of (service as any).mediaReadCache.values()) {
            cached.cachedAt = Date.now() - 20 * 60 * 1000
        }
        const freshFile = path.join(tempDir, 'fresh.png')
        writeFileSync(freshFile, pngBytes)
        ;(service as any).readMediaFileOnce(freshFile)
        expect((service as any).mediaReadCache.size).toBe(1)

        // Failure cache helper bounds direct yt-dlp failure writes too.
        for (let i = 0; i < 1050; i += 1) {
            ;(service as any).recordMediaDownloadFailureKey(`ytdlp:https://example.com/v/${i}`)
        }
        expect((service as any).mediaDownloadFailureCache.size).toBeLessThanOrEqual(1000)
    } finally {
        rmSync(tempDir, { recursive: true, force: true })
    }
})
