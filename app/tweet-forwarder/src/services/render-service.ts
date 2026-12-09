import { Logger } from '@idol-bbq-utils/log'
import { Platform } from '@idol-bbq-utils/spider/types'
import type { Article } from '@/db'
import { type Media, type MediaTool, MediaToolEnum } from '@/types/media'
import {
    galleryDownloadMediaFile,
    getMediaType,
    plainDownloadMediaFile,
    ytDlpDownloadMediaFile,
    writeImgToFile,
    extToMime,
    downloadStreamingMediaFile,
    isDownloadableStreamingMediaUrl,
} from '@/middleware/media'
import { buildCookieHeaderForHost, parseNetscapeCookieToPuppeteerCookie } from '@idol-bbq-utils/spider'
import { isInstagramMediaUrlExpired, normalizeInstagramMediaUrlForCache } from '@idol-bbq-utils/spider'
import {
    articleToText,
    compactArticleToText,
    extractArticleHeadline,
    formatArticleSourceActionLabel,
    formatArticleTimeToken,
    formatMetaline,
    formatWebsiteCardText,
    ImgConverter,
    type ArticleTextOptions,
} from '@idol-bbq-utils/render'
import { existsSync, readFileSync, statSync, unlinkSync } from 'fs'
import { createHash } from 'crypto'
import path from 'path'
import { cloneDeep } from 'lodash'
import { platformPresetHeadersMap, platformNameMap } from '@idol-bbq-utils/spider/const'
import type { MediaType } from '@idol-bbq-utils/spider/types'
import {
    buildArticleMarker,
    buildShortVideoDedupCandidate,
    buildVideoFingerprintCandidate,
    checkExactCrossPlatformMediaDuplicate,
    checkShortVideoCrossPlatformDuplicate,
    checkVideoFingerprintDuplicate,
    ensureSatoriCompatibleImage,
    isPersistentMediaPath,
    markExactCrossPlatformMediaSeen,
    markShortVideoCrossPlatformSeen,
    markVideoFingerprintSeen,
    persistMediaFile,
} from './media-cache-service'
import { isNonLiveOutboundSendMode } from './outbound-send-mode'
import { execFileSync, spawnSync } from 'child_process'

export interface RenderedMediaFile {
    path: string
    media_type: MediaType
    sourceArticleId?: string
    sourceUserId?: string
    content_hash?: string
    size_bytes?: number
    duration_seconds?: number
    persistent?: boolean
    sourceUrl?: string
    width?: number
    height?: number
}

export interface RenderResult {
    text: string
    textCollapseMode?: 'article' | 'compact-article' | 'none'
    cardMediaFiles: Array<RenderedMediaFile>
    originalMediaFiles: Array<RenderedMediaFile>
    mediaFiles: Array<RenderedMediaFile>
    shouldSkipSend?: boolean
    skipReason?: string
}

const CARD_TEXT_TITLE_THRESHOLD = 1000
const LONG_TEXT_CARD_TYPES = new Set(['message_pack', 'summary'])
const INSTAGRAM_STILL_VIDEO_ARTICLE_TYPES = new Set(['story'])
const STILL_VIDEO_FRAME_SAMPLE_FPS = 4
const STILL_VIDEO_ANALYSIS_MAX_SECONDS = 45
const AUDIO_SILENT_MAX_VOLUME_DB = -60
const AUDIO_ANALYSIS_MAX_SECONDS = 30

interface PersistedMediaFile {
    path: string
    hash: string
    media_type: MediaType
    size_bytes: number
    duration_seconds?: number
}

function sleep(ms: number) {
    return new Promise((resolve) => setTimeout(resolve, ms))
}

function shouldRunYtDlpForArticle(
    article: Pick<Article, 'media' | 'extra'> | null | undefined,
    platform?: Platform,
): boolean {
    if (!article) {
        return false
    }
    // TikTok/Akamai currently rejects yt-dlp's curl_cffi fingerprint. The
    // direct CDN + session-cookie-jar download is the supported path; yt-dlp
    // must not be called for TikTok at all, even as a fallback.
    if (platform === Platform.TikTok) {
        return false
    }
    const hasVideoMedia = (item: { type?: unknown } | undefined) => String(item?.type || '').includes('video')
    if ((article.media || []).some(hasVideoMedia)) {
        return true
    }
    const extraMedia = (article.extra as any)?.media
    return Array.isArray(extraMedia) && extraMedia.some(hasVideoMedia)
}

function normalizeMediaDownloadDelayMs(mediaUse: MediaTool | undefined) {
    const fixedDelayMs = Math.floor(Number((mediaUse as any)?.request_interval_ms))
    if (Number.isFinite(fixedDelayMs) && fixedDelayMs > 0) {
        return fixedDelayMs
    }

    const interval = (mediaUse as any)?.request_interval
    const min = Math.max(0, Math.floor(Number(interval?.min || 0)))
    const max = Math.max(min, Math.floor(Number(interval?.max || min)))
    if (max <= 0) {
        return 0
    }

    return min + Math.floor(Math.random() * (max - min + 1))
}

function formatPlatformTag(
    article: Pick<Article, 'platform' | 'username' | 'a_id'>,
    log?: Pick<Logger, 'warn'>,
): string {
    const platformName = platformNameMap[article.platform] || 'Unknown'
    if (platformName === 'Unknown') {
        log?.warn(`Unknown platform for article ${article.a_id}: ${article.platform}`)
    }

    const username = article.username?.trim()
    if (!username || username === platformName) {
        return platformName
    }

    return `${platformName} ${username}`
}

export class RenderService {
    private log?: Logger
    private ArticleConverter = new ImgConverter()
    // Permanent (4xx) download failures, cached so repeated cycles do not re-hit
    // the same dead URL. 5xx/network errors are transient and never cached.
    private mediaDownloadFailureCache = new Map<string, number>()
    private mediaReadCache = new Map<
        string,
        {
            mtimeMs: number
            cachedAt: number
            bytes: number
            entry: { dataUrl: string; dimensions: { width: number; height: number } | null }
        }
    >()
    private mediaReadCacheBytes = 0
    private cardRenderCache = new Map<string, Buffer>()
    private static readonly MEDIA_FAILURE_CACHE_MS = 30 * 60 * 1000
    private static readonly MEDIA_FAILURE_CACHE_LIMIT = 1000
    private static readonly MEDIA_READ_CACHE_MAX_ENTRIES = 32
    private static readonly MEDIA_READ_CACHE_MAX_BYTES = 32 * 1024 * 1024
    private static readonly MEDIA_READ_CACHE_TTL_MS = 10 * 60 * 1000
    private static readonly CARD_RENDER_CACHE_LIMIT = 16

    private isMediaDownloadCachedFailed(url: string): boolean {
        const key = normalizeInstagramMediaUrlForCache(url)
        const until = this.mediaDownloadFailureCache.get(key)
        if (!until) {
            return false
        }
        if (until <= Date.now()) {
            this.mediaDownloadFailureCache.delete(key)
            return false
        }
        return true
    }

    private recordMediaDownloadFailureKey(key: string) {
        const now = Date.now()
        this.mediaDownloadFailureCache.delete(key)
        this.mediaDownloadFailureCache.set(key, now + RenderService.MEDIA_FAILURE_CACHE_MS)
        if (this.mediaDownloadFailureCache.size > RenderService.MEDIA_FAILURE_CACHE_LIMIT) {
            for (const [candidateKey, until] of this.mediaDownloadFailureCache) {
                if (until <= now) {
                    this.mediaDownloadFailureCache.delete(candidateKey)
                }
            }
            while (this.mediaDownloadFailureCache.size > RenderService.MEDIA_FAILURE_CACHE_LIMIT) {
                const oldestKey = this.mediaDownloadFailureCache.keys().next().value
                if (oldestKey === undefined) {
                    break
                }
                this.mediaDownloadFailureCache.delete(oldestKey)
            }
        }
    }

    private cacheMediaDownloadFailure(url: string, error: unknown) {
        const message = error instanceof Error ? error.message : String(error)
        const statusMatch = message.match(/(\d{3})/)
        const status = statusMatch ? Number(statusMatch[1]) : 0
        if (status < 400 || status >= 500) {
            return
        }
        // Key on the normalized URL: Instagram rotates CDN signature params
        // (`oe`/`oh`/`__gda__`/`_nc_*`...) per media model, so raw-URL keys let
        // the same dead image re-burn requests (and bloat this cache) each time
        // the spider re-captures the post. Normalized, one image = one memory.
        const key = normalizeInstagramMediaUrlForCache(url)
        this.recordMediaDownloadFailureKey(key)
    }

    /**
     * Builds a Cookie header for a direct CDN download from the configured
     * Netscape cookie jar. TikTok's signed CDN URLs are accepted only when the
     * request carries the session cookies (ttwid/msToken/sessionid/...); the
     * old tryGetCookie(page-url) path returned no Set-Cookie and every direct
     * video fetch got 403 before yt-dlp even ran.
     */
    private resolveCookieHeaderForUrl(url: string, cookieFile?: string | null) {
        if (!cookieFile) {
            return null
        }
        try {
            const hostname = new URL(url).hostname.toLowerCase()
            const header = buildCookieHeaderForHost(parseNetscapeCookieToPuppeteerCookie(cookieFile), hostname)
            return header || null
        } catch (error) {
            this.log?.warn(`Failed to read cookie jar for direct media download ${cookieFile}: ${error}`)
            return null
        }
    }

    constructor(log?: Logger) {
        this.log = log?.child({ subservice: 'RenderService' })
    }

    /**
     * Process an article into a ready-to-send payload (text + media).
     */
    async process(
        article: Article,
        config: {
            taskId: string
            render_type?: string
            render_features?: Array<string>
            card_features?: Array<string>
            collapsedArticleIds?: Set<string | number>
            mediaConfig?: Media
            preloadedMediaFiles?: Array<RenderedMediaFile>
            deduplication?: boolean
        },
    ): Promise<RenderResult> {
        const { taskId, render_type, mediaConfig, deduplication } = config
        const effectiveDeduplication = deduplication && !isNonLiveOutboundSendMode()
        const cloned_article = cloneDeep(article)

        let maybe_media_files: Array<RenderedMediaFile> = (config.preloadedMediaFiles || []).map((file) => ({
            ...file,
        }))
        let card_media_files: Array<RenderedMediaFile> = []
        let skipReason: string | undefined
        // URLs whose download failed this cycle: their remote media must never reach
        // satori (it would fetch the dead URL and fail the whole render). Dropped
        // before the first render so the strip-and-retry pass is not needed.
        let failedRemoteMediaUrls = new Set<string>()

        // 1. Download/Handle Media Files
        if (mediaConfig) {
            const mediaResult = await this.handleMedia(taskId, cloned_article, mediaConfig, effectiveDeduplication)
            maybe_media_files = [...maybe_media_files, ...(Array.isArray(mediaResult?.files) ? mediaResult.files : [])]
            skipReason = mediaResult?.skipReason
            failedRemoteMediaUrls = new Set(mediaResult?.failedUrls || [])
        }

        let text = ''
        let textCollapseMode: RenderResult['textCollapseMode'] = 'none'

        // Helper: Generate Rendered Image
        const sanitizeArticleForRender = (cardArticle: Article): Article => {
            const sanitized = cloneDeep(cardArticle)
            const ensureMediaArray = (obj: any) => {
                if (!obj || typeof obj !== 'object') return
                if (Array.isArray(obj)) {
                    obj.forEach(ensureMediaArray)
                    return
                }
                if ('media' in obj) {
                    if (obj.media === null || obj.media === undefined) {
                        delete obj.media
                    } else {
                        if (!Array.isArray(obj.media)) {
                            obj.media = [obj.media]
                        }
                        // Templates read `.type`/`.url` on every element; drop anything that is not an object.
                        obj.media = obj.media.filter((item: unknown) => Boolean(item) && typeof item === 'object')
                    }
                }
                for (const key of ['items', 'groups', 'ref', 'extra', 'data']) {
                    if (key in obj && obj[key] && typeof obj[key] === 'object') {
                        ensureMediaArray(obj[key])
                    }
                }
            }
            ensureMediaArray(sanitized)
            return sanitized
        }
        const renderArticleImage = async (cardArticle: Article) => {
            return await this.ArticleConverter.articleToImg(sanitizeArticleForRender(cardArticle), {
                features: this.resolveCardFeatures(config.card_features),
            })
        }
        const generateRenderedImage = async () => {
            // Normalize and drop failed-download media BEFORE hydration: dropping after
            // hydrate cannot match the original URLs anymore (they were replaced by
            // dataURLs), so the dead item stayed in the card while the fallback index
            // shifted one good image into its slot.
            let renderArticle = sanitizeArticleForRender(article)
            if (failedRemoteMediaUrls.size > 0) {
                const dropped = this.dropFailedRemoteMediaForRender(renderArticle, failedRemoteMediaUrls)
                if (dropped.removed > 0) {
                    this.log?.info(
                        `Dropped ${dropped.removed} failed-download media item(s) before render for ${article.platform}:${article.a_id}`,
                    )
                    renderArticle = dropped.article
                }
            }
            const hydratedArticle = this.hydrateArticleMediaForCard(renderArticle, maybe_media_files)
            // Exact-content render cache: the hydrated article is precisely what
            // satori consumes (media inlined as dataURLs), so a stable hash of it
            // plus template/features identifies the render output. Summary-card
            // retry flushes, per-target translation variants and repeated cycles
            // previously re-ran the full satori+resvg pipeline for identical input.
            const cacheKey = `${render_type}:${this.renderCacheKey(hydratedArticle, config)}`
            const cachedBuffer = this.cardRenderCache.get(cacheKey)
            if (cachedBuffer) {
                const path = writeImgToFile(cachedBuffer, `${taskId}-${article.a_id}-rendered.png`)
                this.log?.debug(`Reused cached rendered card for ${article.platform}:${article.a_id}`)
                return path
            }
            try {
                this.log?.debug(`Converting article ${article.a_id} to img...`)
                const imgBuffer = await renderArticleImage(hydratedArticle)
                this.putCardRenderCache(cacheKey, imgBuffer)
                const path = writeImgToFile(imgBuffer, `${taskId}-${article.a_id}-rendered.png`)
                this.log?.debug(`Generated rendered image at ${path}`)
                return path
            } catch (e) {
                const fallback = this.stripRemoteCardMediaForRender(hydratedArticle)
                if (fallback.removed > 0) {
                    try {
                        this.log?.warn(
                            `Retrying article ${article.platform}:${article.a_id} card render without ` +
                                `${fallback.removed} remote media item(s) after render failure: ${this.formatRenderError(
                                    e,
                                )}`,
                        )
                        const fallbackKey = `${cacheKey}:stripped:${fallback.removed}`
                        const fallbackCached = this.cardRenderCache.get(fallbackKey)
                        if (fallbackCached) {
                            return writeImgToFile(fallbackCached, `${taskId}-${article.a_id}-rendered.png`)
                        }
                        const imgBuffer = await renderArticleImage(fallback.article)
                        this.putCardRenderCache(fallbackKey, imgBuffer)
                        const path = writeImgToFile(imgBuffer, `${taskId}-${article.a_id}-rendered.png`)
                        this.log?.debug(`Generated rendered image at ${path}`)
                        return path
                    } catch (fallbackError) {
                        this.logRenderImageError(article, taskId, render_type, config.card_features, fallbackError, e)
                        return null
                    }
                }
                this.logRenderImageError(article, taskId, render_type, config.card_features, e)
                return null
            }
        }

        const appendRenderedCardToMedia = async (position: 'start' | 'end' = 'start') => {
            const renderedPath = await generateRenderedImage()
            if (!renderedPath) {
                return
            }

            const cardMedia = {
                path: renderedPath,
                media_type: 'photo' as MediaType,
                sourceArticleId: article.a_id,
                sourceUserId: article.u_id,
            }
            card_media_files.push(cardMedia)
            if (position === 'start') {
                maybe_media_files.unshift(cardMedia)
            } else {
                maybe_media_files.push(cardMedia)
            }
        }

        if (render_type === 'tag') {
            // Case 1: tag (was source)
            // Output: "From [Platform]"
            // Skip if no media
            if (maybe_media_files.length === 0) {
                this.log?.debug(`Skipping 'tag' mode for text-only article ${article.a_id}`)
                return {
                    text: '',
                    cardMediaFiles: [],
                    originalMediaFiles: [],
                    mediaFiles: [],
                    shouldSkipSend: Boolean(skipReason),
                    skipReason,
                }
            }
            text = this.formatPlatformFrom(article)
            textCollapseMode = 'none'
        } else if (render_type === 'img-tag' || render_type === 'img-tag-dynamic') {
            // Case 2 & 3: img-tag family
            // Check Exemption Logic
            const isVideoPlatform = [Platform.TikTok, Platform.YouTube].includes(article.platform)

            const isVideoType =
                article.media?.some((m) => m.type === 'video') ||
                article.media?.some((m) => m.type === 'video_thumbnail')

            // User requested Bilibili (future) and Video types NOT to be merged
            if (isVideoPlatform || isVideoType) {
                this.log?.info(
                    `Exemption triggered: Forcing text mode for Video/Platform ${article.platform} ${article.a_id}`,
                )
                // Fallback to standard text + media
                text = this.renderText(article, config)
                textCollapseMode = this.resolveArticleTextCollapseMode(render_type)
            } else {
                // Standard Card Logic. Website already renders its full text into
                // the card; sending formatWebsiteCardText as the text block as well
                // duplicates the title/link/attribution in the same message.
                text = this.resolveImgTagText(article, config)
                textCollapseMode = 'none'
                await appendRenderedCardToMedia('start')
            }
        } else if (render_type?.startsWith('img')) {
            // Case 4: Other img-based types (e.g. 'img', 'img-with-meta')
            // Concept: Rendered Image (at start) + Metaline/Empty Text.

            // Check Exemption Logic
            const isVideoPlatform = [Platform.TikTok, Platform.YouTube].includes(article.platform)
            if (isVideoPlatform) {
                this.log?.info(
                    `Exemption triggered: Forcing text mode for Video/Platform ${article.platform} ${article.a_id} in img mode`,
                )
                text = this.renderText(article, config)
                textCollapseMode = this.resolveArticleTextCollapseMode(render_type)
            } else {
                let articleToImgSuccess = false
                const originalMediaCount = maybe_media_files.length
                await appendRenderedCardToMedia('start')
                if (maybe_media_files.length > originalMediaCount) {
                    articleToImgSuccess = true
                }

                const fullText = this.renderText(article, config)
                // If converted to image, usually only want the metaline (or no
                // text at all for pure img). If card render failed, keep the
                // full text so a failed card can never produce an empty message.
                if (render_type === 'img') {
                    text = articleToImgSuccess ? '' : fullText
                    textCollapseMode = articleToImgSuccess ? 'none' : this.resolveArticleTextCollapseMode(render_type)
                } else {
                    text = articleToImgSuccess ? formatMetaline(article) : fullText
                    textCollapseMode = articleToImgSuccess ? 'none' : this.resolveArticleTextCollapseMode(render_type)
                }
            }
        } else if (render_type === 'text-card' || render_type === 'text-compact-card') {
            text = this.renderText(article, config)
            textCollapseMode = this.resolveArticleTextCollapseMode(render_type)
            if (article.platform === Platform.Website) {
                text = formatWebsiteCardText(article)
                textCollapseMode = 'none'
            } else if (
                !LONG_TEXT_CARD_TYPES.has(String(article.type || '')) &&
                text.length > CARD_TEXT_TITLE_THRESHOLD
            ) {
                text = extractArticleHeadline(article)
                textCollapseMode = 'none'
            }
            await appendRenderedCardToMedia('end')
        } else if (render_type === 'text-compact') {
            text = this.renderText(article, config)
            textCollapseMode = 'compact-article'
        } else if (render_type === 'raw-text') {
            // Internal/tool surfaces: send the article content verbatim, no header, no card, no
            // attribution. The content is expected to be a self-contained formatted message.
            text = String(article.content || '').trim()
            textCollapseMode = 'none'
        } else {
            // Case 5: Standard Text
            text = this.renderText(article, config)
            textCollapseMode = 'article'
        }

        return {
            text,
            textCollapseMode,
            cardMediaFiles: card_media_files,
            originalMediaFiles: maybe_media_files.filter(
                (item) => !card_media_files.some((card) => card.path === item.path),
            ),
            mediaFiles: maybe_media_files,
            shouldSkipSend: Boolean(skipReason),
            skipReason,
        }
    }

    /**
     * Clean up temporary files generated during processing
     */
    cleanup(mediaFiles: Array<{ path: string }>) {
        mediaFiles
            .map((i) => i.path)
            .forEach((path) => {
                try {
                    if (existsSync(path) && !isPersistentMediaPath(path)) {
                        unlinkSync(path)
                    }
                } catch (e) {
                    this.log?.error(`Error while unlinking file ${path}: ${e}`)
                }
            })
    }

    /**
     * img-tag 文本行。官推(227_staff)的正文必须留在消息文本里（卡片照发，但不能只把正文锁进卡片）；
     * 其余来源保持既有形态：Website 用平台标签行，其他用身份行。
     */
    private resolveImgTagText(
        article: Article,
        config: {
            render_type?: string
            collapsedArticleIds?: Set<string | number>
            textOriginalOnly?: boolean
        },
    ) {
        const isOfficialX =
            article.platform === Platform.X &&
            String(article.u_id || '')
                .trim()
                .replace(/^@+/, '')
                .toLowerCase() === '227_staff'
        if (isOfficialX) {
            return this.renderText(article, config)
        }
        return article.platform === Platform.Website
            ? formatPlatformTag(article, this.log)
            : this.formatPlatformFrom(article)
    }

    private formatPlatformFrom(article: Article): string {
        if (article.platform === Platform.X) {
            return [
                article.username?.trim(),
                formatArticleTimeToken(article.created_at),
                formatArticleSourceActionLabel(article as any),
            ]
                .filter(Boolean)
                .join(' ')
        }
        if (article.platform === Platform.Website) {
            return formatWebsiteCardText(article)
        }
        return formatPlatformTag(article, this.log)
    }

    renderText(
        article: Article,
        config: {
            render_type?: string
            collapsedArticleIds?: Set<string | number>
            textOriginalOnly?: boolean
        } = {},
    ) {
        const textOptions: ArticleTextOptions = {
            collapsedArticleIds: config.collapsedArticleIds,
            textOriginalOnly: config.textOriginalOnly === true,
        }
        return config.render_type === 'text-compact' || config.render_type === 'text-compact-card'
            ? compactArticleToText(article, textOptions)
            : articleToText(article, textOptions)
    }

    buildCardMediaFromRenderedFiles(files: Array<RenderedMediaFile>, maxItems = 12): NonNullable<Article['media']> {
        const result: NonNullable<Article['media']> = []
        const seen = new Set<string>()

        for (const file of files) {
            if (result.length >= maxItems) {
                break
            }
            if (file.media_type !== 'photo' && file.media_type !== 'video_thumbnail') {
                continue
            }

            const key = file.content_hash || file.sourceUrl || file.path
            if (seen.has(key)) {
                continue
            }
            seen.add(key)

            const dataUrl = this.mediaFileToDataUrl(file.path)
            const url = dataUrl || file.sourceUrl
            if (!url) {
                continue
            }
            const dimensions =
                file.width && file.height
                    ? { width: file.width, height: file.height }
                    : this.mediaFileDimensions(file.path)

            result.push({
                type: file.media_type,
                url,
                alt: file.sourceArticleId ? `media from ${file.sourceArticleId}` : undefined,
                ...(dimensions || {}),
            })
        }

        return result
    }

    private resolveCardFeatures(features?: Array<string>) {
        return Array.from(new Set(features || []))
    }

    private formatRenderError(error: unknown) {
        return error instanceof Error ? error.stack || error.message : String(error)
    }

    private logRenderImageError(
        article: Article,
        taskId: string,
        renderType: string | undefined,
        cardFeatures: Array<string> | undefined,
        error: unknown,
        firstError?: unknown,
    ) {
        const firstErrorText = firstError ? ` first_error=${this.formatRenderError(firstError)}` : ''
        this.log?.error(
            `Error while converting article ${article.platform}:${article.a_id} (${article.type}) to img ` +
                `for task ${taskId} render=${renderType || 'default'} features=${JSON.stringify(
                    this.resolveCardFeatures(cardFeatures),
                )}: ${this.formatRenderError(error)}${firstErrorText}`,
        )
    }

    private isRemoteCardMediaUrl(value: unknown) {
        return typeof value === 'string' && /^https?:\/\//i.test(value)
    }

    /**
     * Removes only the media items whose URL failed to download this cycle. Done
     * before the first render so satori never fetches the dead remote URLs (a
     * remote fetch failure surfaces as "Image size cannot be determined" and used
     * to force a strip-and-re-render pass).
     */
    private dropFailedRemoteMediaForRender(article: Article, failedUrls: Set<string>) {
        const cloned = cloneDeep(article)
        let removed = 0
        const filterList = (media: unknown) => {
            if (!Array.isArray(media)) {
                return media
            }
            return media.filter((mediaItem) => {
                if (
                    mediaItem &&
                    typeof mediaItem === 'object' &&
                    ((mediaItem as any).type === 'photo' || (mediaItem as any).type === 'video_thumbnail') &&
                    failedUrls.has((mediaItem as any).url)
                ) {
                    removed += 1
                    return false
                }
                return true
            })
        }
        const walk = (value: unknown) => {
            if (!value || typeof value !== 'object') {
                return
            }
            if (Array.isArray(value)) {
                value.forEach((item) => walk(item))
                return
            }
            const record = value as Record<string, unknown>
            if (Array.isArray(record.media)) {
                record.media = filterList(record.media)
            }
            for (const key of ['items', 'groups', 'ref', 'extra', 'data']) {
                if (key in record && record[key] && typeof record[key] === 'object') {
                    walk(record[key])
                }
            }
        }
        walk(cloned)
        return { article: cloned, removed }
    }

    private stripRemoteCardMediaForRender(article: Article) {
        const cloned = cloneDeep(article)
        let removed = 0
        const stripRemoteMediaList = (media: unknown) => {
            if (!Array.isArray(media)) {
                return media
            }
            return media.filter((mediaItem) => {
                if (
                    mediaItem &&
                    typeof mediaItem === 'object' &&
                    ((mediaItem as any).type === 'photo' || (mediaItem as any).type === 'video_thumbnail') &&
                    this.isRemoteCardMediaUrl((mediaItem as any).url)
                ) {
                    removed += 1
                    return false
                }
                return true
            })
        }
        const stripSummaryCardMeta = (value: unknown) => {
            if (!value || typeof value !== 'object') {
                return
            }
            if (Array.isArray(value)) {
                value.forEach((item) => stripSummaryCardMeta(item))
                return
            }
            const record = value as Record<string, unknown>
            if (Array.isArray(record.media)) {
                record.media = stripRemoteMediaList(record.media)
                if ((record.media as unknown[]).length === 0 && 'mediaLabel' in record) {
                    delete record.mediaLabel
                }
            }
            if (Array.isArray(record.avatars)) {
                record.avatars.forEach((avatar) => {
                    if (avatar && typeof avatar === 'object' && this.isRemoteCardMediaUrl((avatar as any).url)) {
                        delete (avatar as any).url
                        removed += 1
                    }
                })
            }
            for (const [key, child] of Object.entries(record)) {
                if (key === 'media' || key === 'avatars') {
                    continue
                }
                stripSummaryCardMeta(child)
            }
        }
        const stripInlineHtmlRemoteImages = (value: unknown) => {
            if (!value || typeof value !== 'object') {
                return
            }
            if (Array.isArray(value)) {
                value.forEach((item) => stripInlineHtmlRemoteImages(item))
                return
            }
            const record = value as Record<string, unknown>
            for (const [key, child] of Object.entries(record)) {
                if (typeof child === 'string' && /html$/i.test(key) && /<img\b/i.test(child)) {
                    record[key] = child.replace(/<img\b[^>]*>/gi, (tag: string) => {
                        const srcMatch = tag.match(/\bsrc=(["']?)([^"'\s>]+)\1/i)
                        if (!srcMatch) {
                            return tag
                        }
                        const sourceUrl = this.resolveCardMediaSourceUrl(srcMatch[2]!, cloned.url)
                        if (!this.isRemoteCardMediaUrl(sourceUrl)) {
                            return tag
                        }
                        removed += 1
                        return ''
                    })
                    continue
                }
                stripInlineHtmlRemoteImages(child)
            }
        }
        const visit = (currentArticle: Article | null) => {
            if (!currentArticle) {
                return
            }
            if (this.isRemoteCardMediaUrl(currentArticle.u_avatar)) {
                currentArticle.u_avatar = null
                removed += 1
            }
            if (Array.isArray(currentArticle.media)) {
                const kept = stripRemoteMediaList(currentArticle.media)
                const keptMedia = (Array.isArray(kept) ? kept : []) as NonNullable<Article['media']>
                currentArticle.media = keptMedia
                currentArticle.has_media = keptMedia.length > 0
            }
            stripInlineHtmlRemoteImages(currentArticle.extra?.data)
            if (currentArticle.ref && typeof currentArticle.ref === 'object') {
                visit(currentArticle.ref as Article)
            }
        }
        visit(cloned)
        if (['message_pack_meta', 'website_meta'].includes(String((cloned.extra as any)?.extra_type || ''))) {
            stripSummaryCardMeta((cloned.extra as any).data)
        }
        return { article: cloned, removed }
    }

    private resolveArticleTextCollapseMode(renderType?: string): 'article' | 'compact-article' {
        return renderType === 'text-compact' || renderType === 'text-compact-card' ? 'compact-article' : 'article'
    }

    private hydrateArticleMediaForCard(article: Article, mediaFiles: Array<RenderedMediaFile>) {
        const cloned = cloneDeep(article)
        const hydrate = (currentArticle: Article | null) => {
            if (!currentArticle) {
                return
            }

            const candidateFiles = mediaFiles.filter((file) => {
                if (file.media_type !== 'photo' && file.media_type !== 'video_thumbnail') {
                    return false
                }
                return !file.sourceArticleId || file.sourceArticleId === currentArticle.a_id
            })
            const bySourceUrl = new Map(
                candidateFiles
                    .map((file) => [file.sourceUrl, file] as const)
                    .filter(([sourceUrl]) => Boolean(sourceUrl)),
            )
            let fallbackIndex = 0
            currentArticle.media = (currentArticle.media || []).map((mediaItem) => {
                if (mediaItem.type !== 'photo' && mediaItem.type !== 'video_thumbnail') {
                    return mediaItem
                }

                const file = bySourceUrl.get(mediaItem.url) || candidateFiles[fallbackIndex++]
                const dataUrl = file ? this.mediaFileToDataUrl(file.path) : null
                const dimensions = file ? this.mediaFileDimensions(file.path) : null
                return dataUrl
                    ? {
                          ...mediaItem,
                          url: dataUrl,
                          ...dimensions,
                      }
                    : mediaItem
            })
            this.hydrateInlineHtmlMedia(currentArticle, bySourceUrl)

            if (currentArticle.ref && typeof currentArticle.ref === 'object') {
                hydrate(currentArticle.ref as Article)
            }
        }

        hydrate(cloned)
        return cloned
    }

    private hydrateInlineHtmlMedia(article: Article, mediaBySourceUrl: Map<string | undefined, RenderedMediaFile>) {
        const rawHtml = (article.extra?.data as any)?.raw_html
        if (typeof rawHtml !== 'string' || !/<img\b/i.test(rawHtml)) {
            return
        }

        const nextHtml = rawHtml.replace(
            /(<img\b[^>]*\bsrc=)(["']?)([^"'\s>]+)(\2)/gi,
            (match, prefix: string, quote: string, src: string) => {
                const file =
                    mediaBySourceUrl.get(src) || mediaBySourceUrl.get(this.resolveCardMediaSourceUrl(src, article.url))
                const dataUrl = file ? this.mediaFileToDataUrl(file.path) : null
                if (!dataUrl) {
                    return match
                }
                const srcQuote = quote || '"'
                return `${prefix}${srcQuote}${dataUrl}${srcQuote}`
            },
        )

        if (nextHtml !== rawHtml && article.extra?.data) {
            article.extra.data = {
                ...(article.extra.data as any),
                raw_html: nextHtml,
            }
        }
    }

    private resolveCardMediaSourceUrl(src: string, baseUrl?: string | null) {
        try {
            return new URL(src, baseUrl || undefined).href
        } catch {
            return src
        }
    }

    private mediaFileToDataUrl(filePath: string) {
        try {
            const entry = this.readMediaFileOnce(filePath)
            if (!entry) {
                return null
            }
            return entry.dataUrl
        } catch (e) {
            this.log?.warn(`Failed to inline media for rendered card ${filePath}: ${e}`)
            return null
        }
    }

    private mediaFileDimensions(filePath: string): { width: number; height: number } | null {
        try {
            return this.readMediaFileOnce(filePath)?.dimensions ?? null
        } catch {
            return null
        }
    }

    /**
     * One stat + one read per path: the media store files are content-addressed
     * and immutable, so dataUrl + dimensions can share the same buffer and be
     * cached across renders (summary-card flush previously read and base64-
     * encoded every embedded image twice per variant).
     */
    /**
     * Stable hash of the exact render input: the hydrated article is what satori
     * consumes (media already inlined), so hashing it plus template/features is
     * correct by construction — created_at/id included because the card header
     * renders the post time.
     */
    private renderCacheKey(hydratedArticle: Article, config: { render_type?: string; card_features?: Array<string> }) {
        return createHash('sha256')
            .update(
                JSON.stringify({
                    article: hydratedArticle,
                    features: this.resolveCardFeatures(config.card_features),
                }),
            )
            .digest('hex')
            .slice(0, 40)
    }

    private putCardRenderCache(key: string, buffer: Buffer) {
        if (this.cardRenderCache.has(key)) {
            this.cardRenderCache.delete(key)
        }
        this.cardRenderCache.set(key, buffer)
        if (this.cardRenderCache.size > RenderService.CARD_RENDER_CACHE_LIMIT) {
            const oldest = this.cardRenderCache.keys().next().value
            if (oldest !== undefined) {
                this.cardRenderCache.delete(oldest)
            }
        }
    }

    private deleteMediaReadCacheEntry(filePath: string) {
        const existing = this.mediaReadCache.get(filePath)
        if (!existing) {
            return
        }
        this.mediaReadCache.delete(filePath)
        this.mediaReadCacheBytes = Math.max(0, this.mediaReadCacheBytes - existing.bytes)
    }

    private pruneMediaReadCache(now: number, reserveBytes = 0) {
        for (const [key, item] of this.mediaReadCache) {
            if (now - item.cachedAt > RenderService.MEDIA_READ_CACHE_TTL_MS) {
                this.deleteMediaReadCacheEntry(key)
            }
        }
        while (
            this.mediaReadCache.size > 0 &&
            (this.mediaReadCache.size >= RenderService.MEDIA_READ_CACHE_MAX_ENTRIES ||
                this.mediaReadCacheBytes + reserveBytes > RenderService.MEDIA_READ_CACHE_MAX_BYTES)
        ) {
            const oldestKey = this.mediaReadCache.keys().next().value
            if (oldestKey === undefined) {
                break
            }
            this.deleteMediaReadCacheEntry(oldestKey)
        }
    }

    private readMediaFileOnce(
        filePath: string,
    ): { dataUrl: string; dimensions: { width: number; height: number } | null } | null {
        let mtimeMs: number
        try {
            mtimeMs = statSync(filePath).mtimeMs
        } catch {
            this.deleteMediaReadCacheEntry(filePath)
            return null
        }
        const now = Date.now()
        const cached = this.mediaReadCache.get(filePath)
        if (cached) {
            if (cached.mtimeMs === mtimeMs && now - cached.cachedAt <= RenderService.MEDIA_READ_CACHE_TTL_MS) {
                this.mediaReadCache.delete(filePath)
                this.mediaReadCache.set(filePath, cached)
                return cached.entry
            }
            this.deleteMediaReadCacheEntry(filePath)
        }
        // Transcode formats satori cannot load (e.g. WebP-in-.jpg thumbnails) before inlining;
        // the extension alone is not a reliable content indicator.
        const compatiblePath = ensureSatoriCompatibleImage(filePath, this.log)
        const buffer = readFileSync(compatiblePath)
        const ext = path.extname(compatiblePath).slice(1).toLowerCase()
        const mime = extToMime[ext as keyof typeof extToMime] || 'image/png'
        const entry = {
            dataUrl: `data:${mime};base64,${buffer.toString('base64')}`,
            dimensions: this.parsePngDimensions(buffer) || this.parseJpegDimensions(buffer),
        }
        const bytes = entry.dataUrl.length
        if (bytes <= RenderService.MEDIA_READ_CACHE_MAX_BYTES) {
            this.pruneMediaReadCache(now, bytes)
            this.mediaReadCache.set(filePath, { mtimeMs, cachedAt: now, bytes, entry })
            this.mediaReadCacheBytes += bytes
        }
        return entry
    }

    private parsePngDimensions(buffer: Buffer): { width: number; height: number } | null {
        if (buffer.length < 24 || buffer.subarray(0, 8).toString('hex') !== '89504e470d0a1a0a') {
            return null
        }
        return {
            width: buffer.readUInt32BE(16),
            height: buffer.readUInt32BE(20),
        }
    }

    private parseJpegDimensions(buffer: Buffer): { width: number; height: number } | null {
        if (buffer.length < 4 || buffer[0] !== 0xff || buffer[1] !== 0xd8) {
            return null
        }

        let offset = 2
        while (offset < buffer.length - 9) {
            if (buffer[offset] !== 0xff) {
                offset += 1
                continue
            }
            const marker = buffer[offset + 1]!
            offset += 2
            if (marker === 0xd8 || marker === 0xd9 || (marker >= 0xd0 && marker <= 0xd7)) {
                continue
            }
            const length = buffer.readUInt16BE(offset)
            if (length < 2 || offset + length > buffer.length) {
                return null
            }
            if (
                (marker >= 0xc0 && marker <= 0xc3) ||
                (marker >= 0xc5 && marker <= 0xc7) ||
                (marker >= 0xc9 && marker <= 0xcb) ||
                (marker >= 0xcd && marker <= 0xcf)
            ) {
                return {
                    height: buffer.readUInt16BE(offset + 3),
                    width: buffer.readUInt16BE(offset + 5),
                }
            }
            offset += length
        }
        return null
    }

    private videoThumbnailGroupKey(file: RenderedMediaFile, article: Article) {
        return file.sourceArticleId || article.a_id || file.sourceUrl || file.path
    }

    private generateSingleVideoThumbnail(video: RenderedMediaFile, article: Article): RenderedMediaFile | null {
        try {
            const outputPath = path.join(
                path.dirname(video.path),
                `${path.basename(video.path, path.extname(video.path))}-thumbnail.jpg`,
            )
            const seekSeconds =
                typeof video.duration_seconds === 'number' && video.duration_seconds > 0
                    ? Math.max(0, Math.min(1, video.duration_seconds - 0.1))
                    : 0.5
            execFileSync(
                process.env.FFMPEG_PATH || 'ffmpeg',
                [
                    '-y',
                    '-v',
                    'error',
                    '-ss',
                    seekSeconds.toFixed(3),
                    '-i',
                    video.path,
                    '-frames:v',
                    '1',
                    '-q:v',
                    '2',
                    outputPath,
                ],
                { stdio: 'ignore', timeout: 15_000 },
            )
            const persisted = persistMediaFile(outputPath, {
                article: article as any,
                media_type: 'video_thumbnail',
                source_url: video.sourceUrl,
            })
            const dimensions = this.mediaFileDimensions(persisted.path)
            return {
                path: persisted.path,
                media_type: 'video_thumbnail',
                sourceArticleId: video.sourceArticleId || article.a_id || undefined,
                sourceUserId: video.sourceUserId || article.u_id || undefined,
                sourceUrl: video.sourceUrl,
                ...(dimensions || {}),
                content_hash: persisted.hash,
                size_bytes: persisted.size_bytes,
                duration_seconds: persisted.duration_seconds,
                persistent: true,
            }
        } catch (error) {
            this.log?.warn(`Failed to extract a single video thumbnail for ${article.a_id}: ${error}`)
            return null
        }
    }

    private isInstagramStillVideoCandidate(article: Pick<Article, 'platform' | 'type' | 'url'>, mediaType: MediaType) {
        if (mediaType !== 'video' || article.platform !== Platform.Instagram) {
            return false
        }
        const articleType = String(article.type || '')
            .trim()
            .toLowerCase()
        const articleUrl = String(article.url || '')
        return INSTAGRAM_STILL_VIDEO_ARTICLE_TYPES.has(articleType) || /\/stories\//i.test(articleUrl)
    }

    private probeAudioStreamCount(filePath: string) {
        try {
            const output = execFileSync(
                process.env.FFPROBE_PATH || 'ffprobe',
                ['-v', 'error', '-select_streams', 'a', '-show_entries', 'stream=index', '-of', 'csv=p=0', filePath],
                { encoding: 'utf8', timeout: 10_000 },
            )
            if (!output.trim()) {
                return 0
            }
            return output.split(/\r?\n/).filter((line) => line.trim()).length
        } catch {
            return null
        }
    }

    private probeAudioMaxVolumeDb(filePath: string) {
        const result = spawnSync(
            process.env.FFMPEG_PATH || 'ffmpeg',
            [
                '-v',
                'info',
                '-t',
                String(AUDIO_ANALYSIS_MAX_SECONDS),
                '-i',
                filePath,
                '-vn',
                '-sn',
                '-dn',
                '-af',
                'volumedetect',
                '-f',
                'null',
                '-',
            ],
            { encoding: 'utf8', maxBuffer: 1024 * 1024, timeout: 30_000 },
        )
        if (result.error || result.status !== 0) {
            return null
        }

        const output = `${result.stdout || ''}\n${result.stderr || ''}`
        const match = /max_volume:\s*(-inf|-?\d+(?:\.\d+)?)\s*dB/i.exec(output)
        if (!match) {
            return null
        }
        return match[1] === '-inf' ? Number.NEGATIVE_INFINITY : Number(match[1])
    }

    private isVideoSilent(filePath: string) {
        const audioStreams = this.probeAudioStreamCount(filePath)
        if (audioStreams === null) {
            return false
        }
        if (audioStreams === 0) {
            return true
        }

        const maxVolumeDb = this.probeAudioMaxVolumeDb(filePath)
        return typeof maxVolumeDb === 'number' && maxVolumeDb <= AUDIO_SILENT_MAX_VOLUME_DB
    }

    private isVideoCompletelyStill(filePath: string) {
        try {
            const output = execFileSync(
                process.env.FFMPEG_PATH || 'ffmpeg',
                [
                    '-v',
                    'error',
                    '-t',
                    String(STILL_VIDEO_ANALYSIS_MAX_SECONDS),
                    '-i',
                    filePath,
                    '-map',
                    '0:v:0',
                    '-vf',
                    `fps=${STILL_VIDEO_FRAME_SAMPLE_FPS}`,
                    '-f',
                    'framemd5',
                    'pipe:1',
                ],
                {
                    encoding: 'utf8',
                    maxBuffer: 4 * 1024 * 1024,
                    stdio: ['ignore', 'pipe', 'ignore'],
                    timeout: 45_000,
                },
            )
            const hashes = output
                .split(/\r?\n/)
                .map((line) => line.trim())
                .filter((line) => line && !line.startsWith('#'))
                .map((line) => line.split(',').at(-1)?.trim())
                .filter((hash): hash is string => Boolean(hash))
            return hashes.length > 0 && new Set(hashes).size === 1
        } catch {
            return false
        }
    }

    private shouldTreatVideoAsStaticImage(article: Article, videoPath: string, mediaType: MediaType) {
        if (!this.isInstagramStillVideoCandidate(article, mediaType)) {
            return false
        }
        return this.isVideoSilent(videoPath) && this.isVideoCompletelyStill(videoPath)
    }

    private extractStillVideoPhoto(videoPath: string, article: Article, sourceUrl?: string): PersistedMediaFile | null {
        try {
            const outputPath = path.join(
                path.dirname(videoPath),
                `${path.basename(videoPath, path.extname(videoPath))}-still.jpg`,
            )
            execFileSync(
                process.env.FFMPEG_PATH || 'ffmpeg',
                ['-y', '-v', 'error', '-i', videoPath, '-frames:v', '1', '-q:v', '2', outputPath],
                { stdio: 'ignore', timeout: 15_000 },
            )
            return persistMediaFile(outputPath, {
                article: article as any,
                media_type: 'photo',
                source_url: sourceUrl,
            })
        } catch (error) {
            this.log?.warn(`Failed to extract still photo from Instagram video ${article.a_id}: ${error}`)
            return null
        }
    }

    private normalizeVideoThumbnailsForSend(files: Array<RenderedMediaFile>, article: Article) {
        const result: Array<RenderedMediaFile> = []
        const thumbnailGroups = new Set<string>()
        const videosByGroup = new Map<string, RenderedMediaFile>()

        for (const file of files) {
            const groupKey = this.videoThumbnailGroupKey(file, article)
            if (file.media_type === 'video') {
                videosByGroup.set(groupKey, file)
                result.push(file)
                continue
            }
            if (file.media_type === 'video_thumbnail') {
                if (thumbnailGroups.has(groupKey)) {
                    continue
                }
                thumbnailGroups.add(groupKey)
                result.push(file)
                continue
            }
            result.push(file)
        }

        for (const [groupKey, video] of videosByGroup) {
            if (thumbnailGroups.has(groupKey)) {
                continue
            }
            const generated = this.generateSingleVideoThumbnail(video, article)
            if (generated) {
                thumbnailGroups.add(groupKey)
                result.push(generated)
            }
        }

        return result
    }

    private async handleMedia(
        taskId: string,
        article: Article,
        media: Media,
        deduplication?: boolean,
    ): Promise<{
        files: Array<RenderedMediaFile>
        skipReason?: string
        failedUrls: Array<string>
    }> {
        let maybe_media_files = [] as Array<RenderedMediaFile>
        let currentArticle: Article | null = article
        let skipReason: string | undefined
        let duplicateMediaReason: string | undefined
        let rootProcessedMediaCount = 0
        let rootDuplicateMediaCount = 0
        let rootDuplicateMediaReason: string | undefined
        let articleDepth = 0
        const failedUrls = new Set<string>()
        const isRootNewTweet =
            article.platform === Platform.X &&
            String(article.type || '')
                .trim()
                .toLocaleLowerCase() === 'tweet'
        // Dynamic imports to avoid top-level issues during hot-reload or circular deps, and purely for this logic
        const DB = (await import('@/db')).default

        while (currentArticle) {
            const articleContext = currentArticle
            const currentIsRootArticle = articleDepth === 0
            let new_files = [] as Array<RenderedMediaFile | undefined>
            if (currentArticle.has_media) {
                this.log?.debug(`Downloading media files for ${currentArticle.a_id}`)
                const articleMediaUrls = (currentArticle.media || []).map((item) => item?.url).filter(Boolean)
                const allMediaCachedFailed =
                    articleMediaUrls.length > 0 &&
                    articleMediaUrls.every((url) => this.isMediaDownloadCachedFailed(url))
                // TikTok signed CDN URLs require the session cookies from the
                // configured jar; the page URL itself no longer emits Set-Cookie
                // that the old tryGetCookie path could reuse.
                const directMediaCookie =
                    currentArticle.platform === Platform.TikTok && !allMediaCachedFailed
                        ? this.resolveCookieHeaderForUrl(currentArticle.url, (media.use as any)?.cookie_file)
                        : null

                const finalizeDownloadedFile = async (path: string, sourceUrl?: string, preferredType?: MediaType) => {
                    const resolvedMediaType = preferredType || getMediaType(path)
                    const persisted = persistMediaFile(path, {
                        article: currentArticle as any,
                        media_type: resolvedMediaType,
                        source_url: sourceUrl,
                    })
                    let effectiveMediaType = resolvedMediaType
                    let effectivePersisted: PersistedMediaFile = persisted
                    if (
                        currentArticle &&
                        this.shouldTreatVideoAsStaticImage(currentArticle, persisted.path, resolvedMediaType)
                    ) {
                        const stillPhoto = this.extractStillVideoPhoto(persisted.path, currentArticle, sourceUrl)
                        if (stillPhoto) {
                            this.log?.info(
                                `Downgrading silent still Instagram video ${currentArticle.a_id} to photo for send.`,
                            )
                            effectiveMediaType = 'photo'
                            effectivePersisted = stillPhoto
                        }
                    }
                    if (currentIsRootArticle) {
                        rootProcessedMediaCount += 1
                    }
                    if (deduplication) {
                        try {
                            const platformStr = currentArticle?.platform ? String(currentArticle.platform) : '0'
                            const articleId = currentArticle?.a_id || ''
                            const articleMarker = buildArticleMarker(currentArticle as any)
                            const hash = effectivePersisted.hash
                            const markDuplicate = (reason: string) => {
                                duplicateMediaReason = reason
                                if (currentIsRootArticle) {
                                    rootDuplicateMediaCount += 1
                                    rootDuplicateMediaReason = reason
                                }
                            }

                            const exists = await DB.MediaHash.checkExist(platformStr, hash)
                            if (exists) {
                                if (articleId && exists.a_id === articleId) {
                                    this.log?.debug(
                                        `Media hash ${hash.substring(0, 8)} already recorded for article ${articleId}, keeping file for another formatter/target.`,
                                    )
                                } else if (currentIsRootArticle && isRootNewTweet) {
                                    // A fresh tweet (not a retweet/quote/reply) can legitimately reuse an
                                    // image from an earlier post (e.g. the same release artwork in a new
                                    // announcement). Media dedup exists to avoid forwarding identical
                                    // content, but a new tweet with reused artwork is a new message: keep
                                    // the image and post it.
                                    this.log?.info(
                                        `Media hash ${hash.substring(0, 8)} reused by a new tweet ${articleId}; keeping media for the fresh post.`,
                                    )
                                    await DB.MediaHash.save(platformStr, hash, articleId)
                                } else {
                                    this.log?.info(
                                        `Duplicate media detected (Hash: ${hash.substring(0, 8)}...), skipping.`,
                                    )
                                    markDuplicate(`Duplicate media hash matched ${exists.a_id || 'previous article'}`)
                                    return undefined
                                }
                            } else {
                                await DB.MediaHash.save(platformStr, hash, articleId)
                            }

                            const exactMediaDuplicate = await checkExactCrossPlatformMediaDuplicate(
                                effectiveMediaType,
                                hash,
                                articleMarker,
                            )
                            if (exactMediaDuplicate && !(currentIsRootArticle && isRootNewTweet)) {
                                const duplicateKind = effectiveMediaType === 'video' ? 'video' : 'media'
                                markDuplicate(
                                    `Cross-platform exact ${duplicateKind} duplicate matched ${exactMediaDuplicate.a_id}`,
                                )
                                this.log?.info(
                                    `Skipping ${articleMarker} because ${duplicateKind} hash ${hash.substring(0, 8)} matches ${exactMediaDuplicate.a_id}.`,
                                )
                                return undefined
                            }
                            await markExactCrossPlatformMediaSeen(effectiveMediaType, hash, articleMarker)

                            if (effectiveMediaType === 'video') {
                                const videoFingerprintCandidate = buildVideoFingerprintCandidate(
                                    currentArticle as any,
                                    effectivePersisted,
                                )
                                if (videoFingerprintCandidate) {
                                    const fingerprintDuplicate =
                                        await checkVideoFingerprintDuplicate(videoFingerprintCandidate)
                                    if (fingerprintDuplicate) {
                                        markDuplicate(
                                            `Cross-platform video fingerprint duplicate matched ${fingerprintDuplicate.a_id}`,
                                        )
                                        this.log?.info(
                                            `Skipping ${articleMarker} because video fingerprint (${videoFingerprintCandidate.group}, ${videoFingerprintCandidate.duration_seconds.toFixed(2)}s) matches ${fingerprintDuplicate.a_id}.`,
                                        )
                                        return undefined
                                    }
                                    await markVideoFingerprintSeen(videoFingerprintCandidate)
                                }

                                const shortVideoCandidate = buildShortVideoDedupCandidate(currentArticle as any, [
                                    effectivePersisted,
                                ])
                                if (shortVideoCandidate) {
                                    const shortVideoDuplicate =
                                        await checkShortVideoCrossPlatformDuplicate(shortVideoCandidate)
                                    if (shortVideoDuplicate) {
                                        markDuplicate(
                                            `Cross-platform short video text duplicate matched ${shortVideoDuplicate.a_id}`,
                                        )
                                        this.log?.info(
                                            `Skipping ${articleMarker} because short video text/duration signature (${shortVideoCandidate.group}, ${shortVideoCandidate.duration_seconds.toFixed(2)}s) matches ${shortVideoDuplicate.a_id}.`,
                                        )
                                        return undefined
                                    }
                                    await markShortVideoCrossPlatformSeen(shortVideoCandidate)
                                }
                            }
                        } catch (e) {
                            this.log?.error(`Error during duplicate check: ${e}`)
                        }
                    }
                    const dimensions =
                        effectiveMediaType === 'photo' || effectiveMediaType === 'video_thumbnail'
                            ? this.mediaFileDimensions(effectivePersisted.path)
                            : null
                    return {
                        path: effectivePersisted.path,
                        media_type: effectiveMediaType,
                        sourceArticleId: currentArticle?.a_id || undefined,
                        sourceUserId: currentArticle?.u_id || undefined,
                        sourceUrl,
                        ...dimensions,
                        content_hash: effectivePersisted.hash,
                        size_bytes: effectivePersisted.size_bytes,
                        duration_seconds: effectivePersisted.duration_seconds,
                        persistent: true,
                    }
                }

                // Helper to download a list of media items
                const _handleMedia = async (
                    mediaList: Array<{ url: string; type: MediaType; fallback_urls?: Array<string> }>,
                    overrideType?: boolean,
                    cookieHeader?: string | null,
                ) => {
                    const files = [] as Array<RenderedMediaFile | undefined>
                    for (const [index, mediaItem] of mediaList.entries()) {
                        const { type } = mediaItem
                        // Instagram CDN URLs self-describe their death via the
                        // `oe` hex-epoch param: a URL past its `oe` can never
                        // succeed, so skip straight to the candidate fallbacks
                        // instead of paying a guaranteed-failed request.
                        // (There is no re-sign path in the client; only a fresh
                        // media model or a fallback candidate revives an asset.)
                        const fullChain = [mediaItem.url, ...(mediaItem.fallback_urls || [])]
                        const effectiveChain = fullChain.filter((candidate) => !isInstagramMediaUrlExpired(candidate))
                        if (effectiveChain.length === 0) {
                            this.log?.debug(`All candidates expired for media item of ${mediaItem.url}; skipping`)
                            failedUrls.add(mediaItem.url)
                            files.push(undefined)
                            continue
                        }

                        let downloaded = false
                        for (const candidateUrl of effectiveChain) {
                            if (this.isMediaDownloadCachedFailed(candidateUrl)) {
                                this.log?.debug(`Skipping cached-failed media download for ${candidateUrl}`)
                                continue
                            }
                            try {
                                const requestHeaders = {
                                    ...(cookieHeader ? { cookie: cookieHeader } : {}),
                                    ...((currentArticle?.platform && platformPresetHeadersMap[currentArticle.platform]) ||
                                        {}),
                                }
                                const path = isDownloadableStreamingMediaUrl(candidateUrl)
                                    ? await downloadStreamingMediaFile(candidateUrl, taskId, requestHeaders)
                                    : await plainDownloadMediaFile(candidateUrl, taskId, requestHeaders)

                                files.push(await finalizeDownloadedFile(path, candidateUrl, overrideType ? undefined : type))
                                downloaded = true
                                break
                            } catch (e) {
                                this.log?.error(
                                    `Error while downloading media file: ${e}, skipping ${candidateUrl}${
                                        candidateUrl !== mediaItem.url ? ' (candidate fallback)' : ''
                                    }`,
                                )
                                this.cacheMediaDownloadFailure(candidateUrl, e)
                                // Only 4xx (permanent) failures justify switching
                                // candidates; 5xx/network blips are transient and
                                // the next candidate is likely on the same sick CDN.
                                const message = e instanceof Error ? e.message : String(e)
                                const statusMatch = message.match(/(\d{3})/)
                                const status = statusMatch ? Number(statusMatch[1]) : 0
                                if (status < 400 || status >= 500) {
                                    break
                                }
                            }
                        }
                        if (!downloaded) {
                            failedUrls.add(mediaItem.url)
                            files.push(undefined)
                        }

                        const delayMs = index < mediaList.length - 1 ? normalizeMediaDownloadDelayMs(media.use) : 0
                        if (delayMs > 0) {
                            await sleep(delayMs)
                        }
                    }
                    return files
                }

                const getUniqueExtraMedia = () => {
                    if (!currentArticle?.extra?.media) {
                        return []
                    }

                    const seenUrls = new Set((currentArticle.media || []).map((item) => item.url))
                    return currentArticle.extra.media.filter((item) => {
                        if (!item?.url || seenUrls.has(item.url)) {
                            return false
                        }
                        seenUrls.add(item.url)
                        return true
                    })
                }

                // Tool chain: primary tool first, then configured fallbacks. A
                // fallback runs only when the previous tool produced no files
                // (or threw); a tool that produced files ends the chain.
                const toolChain = [media.use, ...(media.fallbacks || [])]
                    .map((entry: unknown) => (typeof entry === 'string' ? { tool: entry } : entry))
                    .filter((entry): entry is MediaTool => Boolean(entry && (entry as MediaTool).tool))
                if (toolChain.length === 0) {
                    this.log?.warn(
                        `Article ${currentArticle.a_id} has media enabled but no media tool configured; skipping download`,
                    )
                }

                const runTool = async (tool: MediaTool): Promise<Array<RenderedMediaFile | undefined>> => {
                    if (tool.tool === MediaToolEnum.DEFAULT && articleContext.media) {
                        this.log?.debug(`Downloading media with http downloader`)
                        let files = await _handleMedia(articleContext.media, false, directMediaCookie)
                        const uniqueExtraMedia = getUniqueExtraMedia()
                        if (uniqueExtraMedia.length > 0) {
                            files = files.concat(await _handleMedia(uniqueExtraMedia, true, directMediaCookie))
                        }
                        return files
                    }
                    if (tool.tool === MediaToolEnum.GALLERY_DL) {
                        this.log?.debug(`Downloading media with gallery-dl`)
                        // galleryDownloadMediaFile throws on tool failure and returns
                        // [] when the tool ran but genuinely produced nothing.
                        const paths = await galleryDownloadMediaFile(
                            articleContext.url,
                            tool as MediaTool<MediaToolEnum.GALLERY_DL>,
                        )
                        const files: Array<RenderedMediaFile | undefined> = await Promise.all(
                            paths.map((path) => finalizeDownloadedFile(path, currentArticle?.url)),
                        )
                        const uniqueExtraMedia = getUniqueExtraMedia()
                        if (uniqueExtraMedia.length > 0) {
                            files.push(...(await _handleMedia(uniqueExtraMedia, true, directMediaCookie)))
                        }
                        return files.filter((f) => f !== undefined)
                    }
                    if (tool.tool === MediaToolEnum.YT_DLP) {
                        this.log?.debug(`Downloading media with yt-dlp`)
                        let files: Array<RenderedMediaFile | undefined> = []
                        if (articleContext.media) {
                            files = await _handleMedia(articleContext.media, false, directMediaCookie)
                        }
                        // yt-dlp re-resolves the video page and gets a fresh signed URL for
                        // platforms that accept its client fingerprint. It is never a fallback
                        // for TikTok: TikTok/Akamai rejects yt-dlp's curl_cffi fingerprint, and
                        // calling it anyway only burns ~15s per article while masking the real
                        // direct-CDN result. TikTok stays direct-CDN + session-cookie-jar only.
                        if (shouldRunYtDlpForArticle(articleContext, articleContext?.platform)) {
                            const ytDlpCacheKey = `ytdlp:${articleContext.url}`
                            if (this.isMediaDownloadCachedFailed(ytDlpCacheKey)) {
                                this.log?.debug(`Skipping cached-failed yt-dlp download for ${articleContext.url}`)
                            } else {
                                try {
                                    const videoPaths = await ytDlpDownloadMediaFile(
                                        articleContext.url,
                                        tool as MediaTool<MediaToolEnum.YT_DLP>,
                                        `${taskId}-${articleContext.a_id}`,
                                    )
                                    files = files.concat(
                                        await Promise.all(
                                            videoPaths.map((path) => finalizeDownloadedFile(path, currentArticle?.url)),
                                        ),
                                    )
                                } catch (error) {
                                    const message = error instanceof Error ? error.message : String(error)
                                    if (/403|Forbidden|blocked|confirm your age|Sign in/i.test(message)) {
                                        this.recordMediaDownloadFailureKey(ytDlpCacheKey)
                                    }
                                }
                            }
                        }
                        const uniqueExtraMedia = getUniqueExtraMedia()
                        if (uniqueExtraMedia.length > 0) {
                            files = files.concat(await _handleMedia(uniqueExtraMedia, true, directMediaCookie))
                        }
                        return files
                    }
                    return []
                }

                for (let toolIndex = 0; toolIndex < toolChain.length; toolIndex++) {
                    const tool = toolChain[toolIndex]!
                    let files: Array<RenderedMediaFile | undefined> = []
                    try {
                        files = await runTool(tool)
                    } catch (error) {
                        this.log?.warn(
                            `Media tool ${tool.tool} failed for ${currentArticle.a_id}: ${
                                error instanceof Error ? error.message : String(error)
                            }`,
                        )
                    }
                    new_files = files
                    if (files.filter((file) => file !== undefined).length > 0 || toolIndex === toolChain.length - 1) {
                        break
                    }
                    this.log?.warn(
                        `Media tool ${tool.tool} produced no files for ${currentArticle.a_id}; trying the next configured fallback`,
                    )
                }

                if (new_files.length > 0) {
                    // Filter defined
                    const validFiles = this.normalizeVideoThumbnailsForSend(
                        new_files.filter((i): i is RenderedMediaFile => i !== undefined),
                        currentArticle,
                    )
                    this.log?.debug(`Downloaded media files: ${validFiles.map((f) => f.path).join(', ')}`)
                    maybe_media_files = maybe_media_files.concat(validFiles)
                }
            }

            // Traverse references
            if (currentArticle.ref && typeof currentArticle.ref === 'object') {
                currentArticle = currentArticle.ref as Article
            } else {
                currentArticle = null
            }
            articleDepth += 1
        }
        if (
            !skipReason &&
            deduplication &&
            !isRootNewTweet &&
            rootProcessedMediaCount > 0 &&
            rootDuplicateMediaCount === rootProcessedMediaCount
        ) {
            skipReason = rootDuplicateMediaReason || duplicateMediaReason || 'All root article media were duplicates'
        }
        return {
            files: maybe_media_files,
            skipReason,
            failedUrls: Array.from(failedUrls),
        }
    }
}

export { formatPlatformTag, shouldRunYtDlpForArticle }
