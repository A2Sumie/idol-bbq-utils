#!/usr/bin/env bash
set -Eeuo pipefail

# Self-healing monitor for the TikTok live capture watcher.
#
# Runs detached on the remote host (3020e). Every 5 minutes it ensures the
# dedicated `tiktok-live-watch` container is running and that a watcher process
# is alive inside it, relaunching either whenever missing, up to the window
# deadline (next HH:MM from now). Because the watcher runs in the dedicated
# container, routine forwarder deploys never kill it; this monitor only guards
# against container-level crashes or manual kills.
#
# Usage (on the remote host):
#   bash tools/tiktok-live-monitor.sh --handle emma_tsukishiro --until 01:00
#
# Or from the Mac:
#   scp tools/tiktok-live-monitor.sh 3020e:/tmp/ && ssh 3020e 'nohup bash /tmp/tiktok-live-monitor.sh --handle emma_tsukishiro --until 01:00 >/tmp/tt-monitor.log 2>&1 &'

CONTAINER_NAME="${CONTAINER_NAME:-tiktok-live-watch}"
REPO_DIR="${REPO_DIR:-$HOME/idol-bbq-utils}"
WATCHER_LOCAL="${WATCHER_LOCAL:-$REPO_DIR/tools/tiktok-live-watch.ts}"
WATCHER_FALLBACK="/tmp/tiktok-live-watch.ts"
UNTIL="${UNTIL:-01:00}"
HANDLE=""
POLL="${POLL:-15}"
MAX_MINUTES="${MAX_MINUTES:-600}"
CHECK_EVERY="${CHECK_EVERY:-300}"

usage() {
  cat <<'HELP'
Usage: tiktok-live-monitor.sh --handle <handle> [--until HH:MM] [--poll SEC] [--max-minutes N] [--check-every SEC]
HELP
}

while [ $# -gt 0 ]; do
  case "$1" in
    --handle) HANDLE="${2#@}"; shift 2 ;;
    --until) UNTIL="$2"; shift 2 ;;
    --poll) POLL="$2"; shift 2 ;;
    --max-minutes) MAX_MINUTES="$2"; shift 2 ;;
    --check-every) CHECK_EVERY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown arg: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[ -n "$HANDLE" ] || { usage >&2; exit 2; }

deadline() {
  local target now
  target="$(date -d "$UNTIL" +%s)"
  now="$(date +%s)"
  if [ "$target" -le "$now" ]; then
    target="$(date -d "tomorrow $UNTIL" +%s)"
  fi
  echo "$target"
}

DEADLINE="$(deadline)"

ensure_container() {
  if ! docker ps --format '{{.Names}}' | grep -qx "$CONTAINER_NAME"; then
    echo "[monitor $(date '+%F %T %Z')] container $CONTAINER_NAME missing; starting"
    (cd "$REPO_DIR" && docker compose up -d "$CONTAINER_NAME") || true
    sleep 5
  fi
}

ensure_watcher_file() {
  local src="$WATCHER_LOCAL"
  [ -f "$src" ] || src="$WATCHER_FALLBACK"
  [ -f "$src" ] || return 0
  local local_sum remote_sum
  local_sum="$(cksum "$src" | awk '{print $1":"$2}')"
  remote_sum="$(docker exec "$CONTAINER_NAME" sh -lc 'test -f /app/tiktok-live-watch.ts && cksum /app/tiktok-live-watch.ts' 2>/dev/null | awk '{print $1":"$2}' || true)"
  if [ "$local_sum" != "$remote_sum" ]; then
    echo "[monitor $(date '+%F %T %Z')] syncing watcher ($src) into $CONTAINER_NAME"
    docker cp "$src" "$CONTAINER_NAME":/app/tiktok-live-watch.ts || true
  fi
}

relaunch() {
  ensure_container
  ensure_watcher_file
  # Do not remove the lock here: the watcher's acquireLock already reclaims stale
  # locks via PID liveness, and an unconditional rm can race a healthy watcher
  # into running two instances for the same handle.
  docker exec "$CONTAINER_NAME" sh -c '
    mkdir -p /app/archive/tiktok-live
    nohup bun /app/tiktok-live-watch.ts "$1" --until "$2" --poll "$3" --max-minutes "$4" \
      --cookie /app/assets/cookies/tcookies.txt \
      >> "/app/archive/tiktok-live/watch-$1.log" 2>&1 & echo "started=$!"
  ' _ "$HANDLE" "$UNTIL" "$POLL" "$MAX_MINUTES"
}

watcher_alive() {
  # Match only real bun processes: the probing sh's own argv contains the
  # needle string, so a bare cmdline grep always self-matches (2026-09-28 bug).
  docker exec "$CONTAINER_NAME" sh -c '
    needle="$1"
    for d in /proc/[0-9]*; do
      exe=$(readlink "$d/exe" 2>/dev/null) || continue
      case "$exe" in *bun*) : ;; *) continue ;; esac
      if tr "\0" " " < "$d/cmdline" 2>/dev/null | grep -qF "$needle"; then
        exit 0
      fi
    done
    exit 1
  ' _ "tiktok-live-watch.ts $HANDLE" 2>/dev/null
}

echo "[monitor] start handle=$HANDLE until=$UNTIL deadline=$(date -d @"$DEADLINE" '+%F %T %Z') check_every=${CHECK_EVERY}s"
if watcher_alive; then
  echo "[monitor] watcher already alive; not relaunching"
else
  relaunch || echo "[monitor] initial launch failed" >&2
fi

while [ "$(date +%s)" -lt "$DEADLINE" ]; do
  sleep "$CHECK_EVERY"
  # Guard against the end-of-window race: the watcher can exit at its own
  # deadline between our sleep and this check — never relaunch past DEADLINE
  # (2026-09-28: monitor spawned a watcher at 22:00:34 whose --until rolled
  # over to the next day, polling until 06:00).
  [ "$(date +%s)" -ge "$DEADLINE" ] && break
  if ! watcher_alive; then
    echo "[monitor $(date '+%F %T %Z')] watcher dead; relaunching"
    relaunch || echo "[monitor] relaunch failed" >&2
  fi
done
echo "[monitor] window ended $(date '+%F %T %Z')"
