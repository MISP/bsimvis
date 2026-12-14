#!/usr/bin/env bash
# Run this worktree's UI against main or remote Kvrocks without owning that datastore.
set -euo pipefail

WT_ROOT=$(git rev-parse --show-toplevel)
case "$(git rev-parse --git-dir)" in
    */worktrees/*) ;;
    *) echo "Refusing: not a linked worktree." >&2; exit 1 ;;
esac
MAIN_ROOT=$(dirname "$(git rev-parse --git-common-dir)")
cd "$WT_ROOT"
WT_NAME=$(basename "$WT_ROOT")
SESSION="bsimvis-${WT_NAME}-attach"
ENV_FILE=.env.attach
PID_FILE=.attach-redis.pid

env_value() {
    local value
    value=$(sed -n "s/^$1=//p" "$MAIN_ROOT/.env" | tail -n 1)
    value=${value#\"}; value=${value%\"}
    printf '%s' "$value"
}

down() {
    local units pid port
    units=$(systemctl --user list-units --plain --no-legend "bsimvis-${SESSION}-worker-*.scope" "bsimvis-${SESSION}-scan-worker-*.scope" 2>/dev/null | awk '{print $1}') || true
    if [ -n "$units" ]; then
        # shellcheck disable=SC2086
        systemctl --user stop $units 2>/dev/null || true
    fi
    tmux kill-session -t "$SESSION" 2>/dev/null || true
    if [ -f "$PID_FILE" ] && [ -f "$ENV_FILE" ]; then
        pid=$(cat "$PID_FILE")
        port=$(sed -n 's/^REDIS_PORT=//p' "$ENV_FILE" | tail -n 1)
        if [[ "$pid" =~ ^[0-9]+$ && "$port" =~ ^[0-9]+$ ]] &&
            ps -p "$pid" -o args= 2>/dev/null | grep -Fq "redis-server 127.0.0.1:$port"; then
            kill "$pid"
        fi
        rm -f "$PID_FILE"
    fi
    echo "Stopped $SESSION."
}

if [ "${1:-}" = --down ]; then
    [ "$#" -eq 1 ] || { echo "--down takes no other options" >&2; exit 2; }
    down
    exit 0
fi

TARGET=; REMOTE=; WORKERS=0; SCAN_ONLY=false
while [ "$#" -gt 0 ]; do
    case "$1" in
        --main|--remote)
            [ -z "$TARGET" ] || { echo "Choose one target." >&2; exit 2; }
            TARGET=$1
            if [ "$1" = --remote ]; then
                [ "$#" -ge 2 ] || { echo "--remote needs HOST[:PORT]." >&2; exit 2; }
                REMOTE=$2; shift
            fi ;;
        --workers)
            [ "$#" -ge 2 ] && [[ "$2" =~ ^[0-9]+$ ]] || { echo "--workers needs a nonnegative count." >&2; exit 2; }
            WORKERS=$((10#$2)); shift ;;
        --scan-only) SCAN_ONLY=true ;;
        *) echo "Usage: $0 (--main | --remote HOST[:PORT]) [--workers N] [--scan-only] | --down" >&2; exit 2 ;;
    esac
    shift
done
[ -n "$TARGET" ] || { echo "Choose --main or --remote HOST[:PORT]." >&2; exit 2; }
if $SCAN_ONLY && [ "$WORKERS" -eq 0 ]; then
    echo "--scan-only needs --workers N." >&2; exit 2
fi

OFF=$(( ($(cksum <<<"$WT_NAME" | cut -d' ' -f1) % 50) * 10 ))
APP_PORT=${ATTACH_APP_PORT:-$((5101 + OFF))}
LOCAL_REDIS_PORT=$((6901 + OFF))
if [ "$TARGET" = --main ]; then
    [ -f "$MAIN_ROOT/.env" ] || { echo "Main .env is missing." >&2; exit 1; }
    KV_HOST=$(env_value KVROCKS_HOST); KV_HOST=${KV_HOST:-localhost}
    KV_PORT=$(env_value KVROCKS_PORT); KV_PORT=${KV_PORT:-6666}
    REDIS_HOST=$(env_value REDIS_HOST); REDIS_HOST=${REDIS_HOST:-localhost}
    REDIS_PORT=$(env_value REDIS_PORT); REDIS_PORT=${REDIS_PORT:-6379}
    [ "$KV_HOST" = 0.0.0.0 ] && KV_HOST=localhost
    [ "$REDIS_HOST" = 0.0.0.0 ] && REDIS_HOST=localhost
    READONLY=0
else
    [[ "$REMOTE" =~ ^[A-Za-z0-9._-]+(:[0-9]+)?$ ]] || { echo "Invalid HOST[:PORT]." >&2; exit 2; }
    KV_HOST=${REMOTE%%:*}
    KV_PORT=6666
    [ "$REMOTE" = "$KV_HOST" ] || KV_PORT=${REMOTE#*:}
    REDIS_HOST=127.0.0.1
    REDIS_PORT=$LOCAL_REDIS_PORT
    READONLY=1
fi
for port in "$APP_PORT" "$REDIS_PORT" "$KV_PORT"; do
    [[ "$port" =~ ^[0-9]+$ ]] && [ "$port" -ge 1 ] && [ "$port" -le 65535 ] || { echo "Invalid port: $port" >&2; exit 2; }
done
WORKER_ARGS=
$SCAN_ONLY && WORKER_ARGS=--scan-only

# An attach session owns only its app, worker scopes, and (remote mode) local Redis.
down >/dev/null
if (echo > /dev/tcp/127.0.0.1/"$APP_PORT") 2>/dev/null; then
    echo "App port $APP_PORT is busy (set ATTACH_APP_PORT)." >&2; exit 1
fi
if [ "$TARGET" = --remote ] && (echo > /dev/tcp/127.0.0.1/"$REDIS_PORT") 2>/dev/null; then
    echo "Local Redis port $REDIS_PORT is busy." >&2; exit 1
fi

for path in bin bsimvis/app/static/vendor; do
    source_path="$MAIN_ROOT/$path"
    [ -e "$source_path" ] || { echo "Missing $source_path" >&2; exit 1; }
    if [ -e "$path" ] && [ ! -L "$path" ]; then
        echo "Refusing to replace $path." >&2; exit 1
    fi
    ln -sfn "$source_path" "$path"
done
[ -f "$MAIN_ROOT/bsimvis_config.toml" ] || { echo "Main config is missing." >&2; exit 1; }
cp "$MAIN_ROOT/bsimvis_config.toml" bsimvis_config.toml

cat > "$ENV_FILE" <<EOF
GHIDRA_INSTALL_DIR=$WT_ROOT/bin/ghidra_12.1_PUBLIC
APP_HOST=127.0.0.1
APP_PORT=$APP_PORT
KVROCKS_HOST=$KV_HOST
KVROCKS_PORT=$KV_PORT
REDIS_HOST=$REDIS_HOST
REDIS_PORT=$REDIS_PORT
WORKERS_COUNT=$WORKERS
SCAN_WORKERS_COUNT=0
WORKER_ARGS=$WORKER_ARGS
BSIMVIS_READONLY=$READONLY
PROJECT_NAME=$SESSION
DOCKER_DATASTORES=false
ENABLE_MILVUS=false
EOF

# Intel keys only in main mode: a remote attach must never send lookups from here.
if [ "$TARGET" = --main ]; then
    # MISP keys are named per instance (`key_env` in [[misp.instances]]): forward every MISP_*.
    for k in MB_API_KEY MWDB_API_KEY VT_API_KEY $(grep -oE '^MISP_[A-Z0-9_]*' "$MAIN_ROOT/.env" | sort -u); do
        v=$(env_value "$k")
        [ -z "$v" ] || printf '%s=%s\n' "$k" "$v" >> "$ENV_FILE"
    done
fi

if ! redis-cli -h "$KV_HOST" -p "$KV_PORT" ping | grep -qx PONG; then
    echo "Kvrocks at $KV_HOST:$KV_PORT is unavailable." >&2; exit 1
fi
if [ "$TARGET" = --main ]; then
    if ! redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ping | grep -qx PONG; then
        echo "Main Redis at $REDIS_HOST:$REDIS_PORT is unavailable." >&2; exit 1
    fi
else
    "$WT_ROOT/bin/redis-server" --bind 127.0.0.1 --port "$REDIS_PORT" \
        --save '' --appendonly no --daemonize yes --pidfile "$WT_ROOT/$PID_FILE" --logfile /dev/null
fi

cleanup_on_error() { "$0" --down >/dev/null; }
trap cleanup_on_error ERR
ENV_FILE="$ENV_FILE" ./launch_tmux.sh --no-datastores
trap - ERR
echo "Attached UI: http://127.0.0.1:$APP_PORT (session $SESSION)"
