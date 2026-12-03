#!/usr/bin/env bash
# Finalize / merge a tiktok-live session dir into one continuous, constant-resolution file.
#
# Guarantees:
#   - Scans ALL keyframe resolutions across ALL part*.mkv files (never blindly locks onto part01).
#   - Target canvas WxH = highest pixel-area resolution with >=2% keyframe share (fallback max area / 720x1280).
#   - Single-part constant-resolution video: fast lossless remux (-map 0:v:0 -map 0:a:0 -sn -dn -c copy).
#   - Mid-stream resolution shift (e.g. WebRTC 640x1280 <-> 432x864) OR multi-part / ao parts:
#     normalizes every part to locked WxH (scale+pad+setsar=1, yuv420p, detected clean FPS, AAC 48k stereo),
#     renders 22/7 logo video for audio-only (ao) parts, concatenates, and verifies constant output resolution.
#
# Usage (inside container or any host with ffmpeg/ffprobe/python3):
#   tiktok-live-merge.sh <session-dir> [logo-image] [output-path]
# Output defaults to <session-dir>/merged.mkv (supports .mp4 with +faststart).
set -Eeuo pipefail

DIR="${1:?usage: tiktok-live-merge.sh <session-dir> [logo-image] [output-path]}"
LOGO="${2:-/app/assets/227-logo.jpg}"
OUT="${3:-$DIR/merged.mkv}"
OUT="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$OUT")"
FFMPEG="${FFMPEG:-ffmpeg}"
FFPROBE="${FFPROBE:-ffprobe}"

[ -d "$DIR" ] || { echo "session dir not found: $DIR" >&2; exit 2; }

shopt -s nullglob
PARTS=("$DIR"/part*.mkv)
shopt -u nullglob
[ "${#PARTS[@]}" -gt 0 ] || { echo "no part*.mkv in $DIR" >&2; exit 2; }

# Analyze all parts' keyframe resolutions and FPS in one structured pass.
PLAN_JSON="$(python3 - "$FFPROBE" "${PARTS[@]}" <<'PY'
import json, subprocess, sys
ffprobe = sys.argv[1]
parts = sys.argv[2:]
part_info = []
global_counts = {}
fps_candidates = []

for p in parts:
    meta = subprocess.run(
        [ffprobe, "-v", "error", "-show_entries", "stream=codec_type,codec_name,width,height,r_frame_rate,avg_frame_rate", "-of", "json", p],
        capture_output=True, text=True, check=False,
    )
    streams = []
    if meta.returncode == 0 and meta.stdout.strip():
        try:
            streams = json.loads(meta.stdout).get("streams") or []
        except Exception:
            streams = []
    v = next((s for s in streams if s.get("codec_type") == "video"), None)
    a = next((s for s in streams if s.get("codec_type") == "audio"), None)
    res_counts = {}
    if v:
        kf = subprocess.run(
            [ffprobe, "-v", "error", "-skip_frame", "nokey", "-select_streams", "v:0",
             "-show_entries", "frame=width,height", "-of", "csv=p=0", p],
            capture_output=True, text=True, check=False,
        )
        for line in (kf.stdout or "").splitlines():
            bits = line.strip().split(",")
            if len(bits) >= 2 and bits[0].isdigit() and bits[1].isdigit():
                w, h = int(bits[0]), int(bits[1])
                if w > 0 and h > 0:
                    key = f"{w}x{h}"
                    res_counts[key] = res_counts.get(key, 0) + 1
                    global_counts[key] = global_counts.get(key, 0) + 1
        if not res_counts and v.get("width") and v.get("height"):
            key = f"{int(v['width'])}x{int(v['height'])}"
            res_counts[key] = 1
            global_counts[key] = global_counts.get(key, 0) + 1
        for rate_key in ("avg_frame_rate", "r_frame_rate"):
            raw = str(v.get(rate_key) or "")
            if "/" in raw:
                num, den = raw.split("/", 1)
                if num.isdigit() and den.isdigit() and int(den) > 0 and int(num) > 0:
                    fps = int(num) / int(den)
                    if 10.0 <= fps <= 120.0:
                        fps_candidates.append(fps)
                        break
    part_info.append({
        "path": p,
        "has_video": bool(v),
        "has_audio": bool(a),
        "resolutions": res_counts,
    })

total_kf = sum(global_counts.values())
chosen_w, chosen_h = 720, 1280
if global_counts:
    def area(k):
        w, h = map(int, k.split("x"))
        return w * h
    significant = [k for k, c in global_counts.items() if total_kf == 0 or (c / total_kf) >= 0.02]
    pool = significant if significant else list(global_counts.keys())
    best_key = max(pool, key=lambda k: (area(k), global_counts[k]))
    chosen_w, chosen_h = map(int, best_key.split("x"))
    # Ensure even dimensions for yuv420p/libx264.
    chosen_w -= chosen_w % 2
    chosen_h -= chosen_h % 2

# Pick clean standard FPS close to source median (default 30).
chosen_fps = 30
if fps_candidates:
    med = sorted(fps_candidates)[len(fps_candidates) // 2]
    for std in (24, 25, 30, 50, 60):
        if abs(med - std) <= 2.0:
            chosen_fps = std
            break
    else:
        chosen_fps = max(15, min(60, round(med)))

single_stable_copy = (
    len(part_info) == 1
    and part_info[0]["has_video"]
    and part_info[0]["has_audio"]
    and len(global_counts) == 1
)
print(json.dumps({
    "width": chosen_w,
    "height": chosen_h,
    "fps": chosen_fps,
    "global_counts": global_counts,
    "single_stable_copy": single_stable_copy,
    "parts": part_info,
}))
PY
)"

W="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["width"])' "$PLAN_JSON")"
H="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["height"])' "$PLAN_JSON")"
FPS="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["fps"])' "$PLAN_JSON")"
SINGLE_COPY="$(python3 -c 'import json,sys; print("1" if json.loads(sys.argv[1])["single_stable_copy"] else "0")' "$PLAN_JSON")"
GLOBAL_COUNTS="$(python3 -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1])["global_counts"]))' "$PLAN_JSON")"

echo "[merge] canvas=${W}x${H} fps=${FPS} parts=${#PARTS[@]} single_stable_copy=${SINGLE_COPY} keyframe_resolutions=${GLOBAL_COUNTS}"

EXTRA_OUT_ARGS=()
case "$OUT" in
  *.mp4|*.MP4|*.m4v) EXTRA_OUT_ARGS=(-movflags +faststart) ;;
esac

if [ "$SINGLE_COPY" = "1" ]; then
  echo "[merge] single part with constant ${W}x${H}; lossless remux -> $OUT"
  "$FFMPEG" -hide_banner -loglevel error -y -i "${PARTS[0]}" \
    -map 0:v:0 -map 0:a:0 -sn -dn -c copy "${EXTRA_OUT_ARGS[@]}" "$OUT"
else
  LIST="$DIR/.merge-concat.txt"
  : > "$LIST"
  cleanup_tmp() {
    rm -f "$LIST" "$DIR"/part*.merge.mp4
  }
  trap cleanup_tmp EXIT

  for p in "${PARTS[@]}"; do
    base="${p%.mkv}"
    has_v="$("$FFPROBE" -v error -select_streams v:0 -show_entries stream=codec_name -of csv=p=0 "$p" 2>/dev/null || true)"
    if [ -n "$has_v" ]; then
      echo "[merge] $(basename "$p"): normalizing to constant ${W}x${H}@${FPS}fps"
      "$FFMPEG" -hide_banner -loglevel error -y -i "$p" \
        -map 0:v:0 -map 0:a:0 -sn -dn \
        -c:v libx264 -preset veryfast -crf 18 -pix_fmt yuv420p -r "$FPS" \
        -vf "scale=${W}:${H}:force_original_aspect_ratio=decrease,pad=${W}:${H}:(ow-iw)/2:(oh-ih)/2,setsar=1" \
        -c:a aac -b:a 128k -ar 48000 -ac 2 "$base.merge.mp4"
    else
      [ -f "$LOGO" ] || { echo "logo not found for audio-only part: $LOGO" >&2; exit 2; }
      echo "[merge] $(basename "$p"): audio-only, rendering ${W}x${H}@${FPS}fps logo track"
      "$FFMPEG" -hide_banner -loglevel error -y -loop 1 -i "$LOGO" -i "$p" \
        -filter_complex "[0:v]scale=${W}:${H}:force_original_aspect_ratio=increase,crop=${W}:${H},gblur=sigma=25[bg];[0:v]scale='min(iw,${W})*0.6':-1[fg];[bg][fg]overlay=(W-w)/2:(H-h)/2,setsar=1[v]" \
        -map "[v]" -map 1:a:0 -sn -dn \
        -c:v libx264 -preset veryfast -crf 18 -pix_fmt yuv420p -r "$FPS" \
        -c:a aac -b:a 128k -ar 48000 -ac 2 -shortest "$base.merge.mp4"
    fi
    printf "file '%s'\n" "$(basename "$base.merge.mp4")" >> "$LIST"
  done

  if [ "${#PARTS[@]}" -eq 1 ]; then
    "$FFMPEG" -hide_banner -loglevel error -y -i "${PARTS[0]%.mkv}.merge.mp4" \
      -c copy "${EXTRA_OUT_ARGS[@]}" "$OUT"
  else
    (cd "$DIR" && "$FFMPEG" -hide_banner -loglevel error -y -f concat -safe 0 -i ".merge-concat.txt" \
      -c copy "${EXTRA_OUT_ARGS[@]}" "$OUT")
  fi
fi

# Post-check: verify output has exactly one invariant keyframe resolution matching WxH.
OUT_RES="$("$FFPROBE" -v error -skip_frame nokey -select_streams v:0 -show_entries frame=width,height -of csv=p=0 "$OUT" | awk -F, 'NF>=2 && $1+0>0 && $2+0>0 {print ($1+0)"x"($2+0)}' | sort -u | tr '\n' ' ' | xargs)"
dur_out="$("$FFPROBE" -v error -show_entries format=duration -of csv=p=0 "$OUT")"
echo "[merge] wrote $OUT duration=${dur_out}s output_resolutions=[${OUT_RES}]"
if [ "$OUT_RES" != "${W}x${H}" ]; then
  echo "[merge] ERROR: output resolution mismatch: expected ${W}x${H}, got ${OUT_RES}" >&2
  exit 3
fi
