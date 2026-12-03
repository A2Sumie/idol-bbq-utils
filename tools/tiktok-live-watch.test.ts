import { describe, expect, test } from 'bun:test'
import fs from 'fs'
import os from 'os'
import path from 'path'
import {
  buildCookieHeaderForHost,
  parseCookies,
  parseKeyframeResolutions,
  pickPullUrls,
  rankCandidate,
  resolveSingleVariantM3u8,
  sortCandidates,
} from './tiktok-live-watch'

describe('tiktok-live-watch cookie handling', () => {
  test('preserves HttpOnly + host-only domain semantics, filters expired, and deduplicates per host', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tt-watch-test-'))
    try {
      const jar = path.join(dir, 'tcookies.txt')
      const now = 2_000_000_000
      fs.writeFileSync(
        jar,
        [
          '# Netscape HTTP Cookie File',
          `#HttpOnly_.tiktok.com\tTRUE\t/\tTRUE\t${now + 3600}\tsessionid\tsess-live`,
          `#HttpOnly_.tiktok.com\tTRUE\t/\tTRUE\t${now + 3600}\tttwid\tttwid-live`,
          `.tiktok.com\tTRUE\t/\tTRUE\t${now + 3600}\tmsToken\tparent-ms`,
          `www.tiktok.com\tFALSE\t/\tTRUE\t${now + 3600}\tmsToken\twww-ms`,
          `.tiktok.com\tTRUE\t/\tTRUE\t${now - 10}\tsid_expired\told-val`,
          `.instagram.com\tTRUE\t/\tTRUE\t${now + 3600}\tsessionid\tig-other`,
        ].join('\n'),
        'utf8',
      )

      const parsed = parseCookies(jar, now)
      expect(parsed.map((c) => `${c.domain}:${c.name}:${c.httpOnly}`)).toEqual([
        '.tiktok.com:sessionid:true',
        '.tiktok.com:ttwid:true',
        '.tiktok.com:msToken:false',
        'www.tiktok.com:msToken:false',
      ])

      const wwwHeader = buildCookieHeaderForHost(parsed, 'www.tiktok.com')
      expect(wwwHeader).toContain('msToken=www-ms')
      expect(wwwHeader).not.toContain('parent-ms')
      expect(wwwHeader).toContain('sessionid=sess-live')
      expect(wwwHeader).toContain('ttwid=ttwid-live')

      const webcastHeader = buildCookieHeaderForHost(parsed, 'webcast.tiktok.com')
      expect(webcastHeader).toContain('msToken=parent-ms')
      expect(webcastHeader).not.toContain('www-ms')
      expect(webcastHeader).toContain('sessionid=sess-live')
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe('tiktok-live-watch quality selection & resolution lock', () => {
  test('selects origin 960x1920 over hd 720x1440 and never ranks ao or bytevc1-flv ahead of h264 video', () => {
    const streamData = {
      data: {
        ao: {
          main: {
            flv: 'https://pull.invalid/stage/stream-1.flv?only_audio=1&sign=a',
            hls: '',
            sdk_params: JSON.stringify({ VCodec: 'h264', resolution: '', vbitrate: 0 }),
          },
        },
        hd: {
          main: {
            flv: 'https://pull.invalid/stage/stream-1_hd.flv?sign=b',
            hls: 'https://pull.invalid/stage/stream-1_hd/index.m3u8?sign=b',
            sdk_params: JSON.stringify({ VCodec: 'h264', resolution: '720x1440', vbitrate: 1000000 }),
          },
        },
        origin: {
          main: {
            flv: 'https://pull.invalid/stage/stream-1_or4.flv?sign=c',
            hls: 'https://pull.invalid/stage/stream-1_or4/index.m3u8?sign=c',
            sdk_params: JSON.stringify({ VCodec: 'h264', resolution: '960x1920', vbitrate: 1000000 }),
          },
        },
        uhd_hevc: {
          main: {
            flv: 'https://pull.invalid/stage/stream-1_uhd5.flv?sign=d',
            hls: '',
            sdk_params: JSON.stringify({ VCodec: 'bytevc1', resolution: '1080x1920', vbitrate: 4000000 }),
          },
        },
      },
    }
    const roomData = {
      stream_url: {
        live_core_sdk_data: {
          pull_data: {
            options: {
              qualities: [
                { sdk_key: 'origin', level: 10, name: 'Original' },
                { sdk_key: 'hd', level: 3, name: '720p' },
              ],
            },
            stream_data: JSON.stringify(streamData),
          },
        },
      },
    }
    const sorted = sortCandidates(pickPullUrls(roomData))
    expect(sorted[0]?.quality).toBe('origin')
    expect(sorted[0]?.kind).toBe('flv')
    expect(sorted[1]?.quality).toBe('origin')
    expect(sorted[1]?.kind).toBe('hls')
    expect(sorted[sorted.length - 1]?.isAudioOnly).toBe(true)
    const hevcFlv = sorted.find((c) => c.quality === 'uhd_hevc')!
    const hdFlv = sorted.find((c) => c.quality === 'hd' && c.kind === 'flv')!
    expect(rankCandidate(hdFlv)).toBeGreaterThan(rankCandidate(hevcFlv))
  })

  test('honors session quality lock on reconnect and does not mislabel _hd.flv rtmp_pull_url as origin', () => {
    const fallbackOnly = pickPullUrls({
      stream_url: {
        rtmp_pull_url: 'https://pull.invalid/stage/stream-1_hd.flv?sign=x',
      },
    })
    expect(fallbackOnly[0]?.quality).toBe('hd')

    const cands = pickPullUrls({
      stream_url: {
        live_core_sdk_data: {
          pull_data: {
            stream_data: JSON.stringify({
              data: {
                origin: {
                  main: {
                    flv: 'https://pull.invalid/s_or4.flv?sign=1',
                    sdk_params: JSON.stringify({ VCodec: 'h264', resolution: '960x1920', vbitrate: 1000000 }),
                  },
                },
                uhd_h: {
                  main: {
                    flv: 'https://pull.invalid/s_uhdh.flv?sign=2',
                    sdk_params: JSON.stringify({ VCodec: 'h264', resolution: '960x1920', vbitrate: 4000000 }),
                  },
                },
              },
            }),
          },
        },
      },
    })
    const locked = sortCandidates(cands, { quality: 'uhd_h', width: 960, height: 1920, pixels: 960 * 1920 })
    expect(locked[0]?.quality).toBe('uhd_h')
  })

  test('resolves ABR master m3u8 to single highest-resolution H.264 variant', () => {
    const master = [
      '#EXTM3U',
      '#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=480x960,CODECS="avc1.64001f,mp4a.40.2"',
      'sd/index.m3u8',
      '#EXT-X-STREAM-INF:BANDWIDTH=3000000,RESOLUTION=960x1920,CODECS="avc1.640028,mp4a.40.2"',
      'origin/index.m3u8',
    ].join('\n')
    expect(resolveSingleVariantM3u8('https://cdn.example.invalid/live/master.m3u8', master)).toBe(
      'https://cdn.example.invalid/live/origin/index.m3u8',
    )
    expect(resolveSingleVariantM3u8('https://cdn.example.invalid/live/index.m3u8', '#EXTM3U\n#EXTINF:2.0,\nseg1.m4s')).toBe(
      'https://cdn.example.invalid/live/index.m3u8',
    )
  })

  test('detects mid-stream keyframe resolution drift', () => {
    const stable = parseKeyframeResolutions('640,1280\n640,1280\n640,1280\n')
    expect(stable).toEqual({ counts: { '640x1280': 3 }, stable: true, dominant: '640x1280' })

    const drifted = parseKeyframeResolutions('640,1280\n432,864\n640,1280\n320,640\n640,1280\n')
    expect(drifted.stable).toBe(false)
    expect(drifted.dominant).toBe('640x1280')
    expect(drifted.counts).toEqual({ '640x1280': 3, '432x864': 1, '320x640': 1 })
  })
})
