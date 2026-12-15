#!/usr/bin/env bash
# Run a local hyperd with HTTP V3 transactions enabled, for check_transactions.py.
#
#   hyperd.sh start IMAGE [hyperd run flags...]   start the container and wait until it answers
#   hyperd.sh restart                              restart it, which drops open transactions
#   hyperd.sh sessions [N]                         last N queries in the server log, with their session id
#   hyperd.sh stop                                 remove the container
#
# Environment: HYPERD_IMAGE (instead of IMAGE), HYPERD_CONTAINER (default hyperd-txn-check),
# HYPERD_PORT (host port, default 7485), HYPERD_PLATFORM (default linux/amd64).
set -euo pipefail

NAME="${HYPERD_CONTAINER:-hyperd-txn-check}"
PORT="${HYPERD_PORT:-7485}"
PLATFORM="${HYPERD_PLATFORM:-linux/amd64}"
URL="http://127.0.0.1:${PORT}/v3/query"

die() {
  echo "hyperd.sh: $*" >&2
  exit 1
}

wait_ready() {
  local state code
  for _ in $(seq 1 90); do
    state=$(docker inspect -f '{{.State.Status}}' "$NAME" 2>/dev/null || echo missing)
    if [ "$state" != running ]; then
      docker logs --tail 20 "$NAME" >&2 2>&1 || true
      die "container $NAME is $state"
    fi
    code=$(curl -s -o /dev/null -w '%{http_code}' -m 3 -X POST "$URL" \
      -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}' || true)
    if [ "$code" = 200 ]; then
      echo "hyperd ready at http://127.0.0.1:${PORT}"
      return
    fi
    sleep 1
  done
  die "no answer from $URL after 90 s"
}

case "${1:-}" in
  start)
    shift
    image="${HYPERD_IMAGE:-}"
    if [ $# -gt 0 ] && [ "${1#-}" = "$1" ]; then
      image="$1"
      shift
    fi
    [ -n "$image" ] || die "usage: hyperd.sh start IMAGE [hyperd run flags...] (or set HYPERD_IMAGE)"
    if docker inspect "$NAME" >/dev/null 2>&1; then
      die "container $NAME already exists; run 'hyperd.sh stop' first or set HYPERD_CONTAINER"
    fi
    # --log-dir=/tmp puts the query log at /tmp/hyperd.log, which 'sessions' and
    # check_transactions.py --container read.
    docker run -d --name "$NAME" --platform "$PLATFORM" -p "127.0.0.1:${PORT}:7483" \
      --entrypoint /opt/hyper/bin/hyperd "$image" run \
      --no-password --init-user=tableau_internal_user \
      --listen-connection=http://0.0.0.0:7483 --log-dir=/tmp \
      --grpc-transactions=true "$@" >/dev/null
    wait_ready
    ;;
  restart)
    docker restart "$NAME" >/dev/null
    wait_ready
    ;;
  sessions)
    docker exec "$NAME" cat /tmp/hyperd.log |
      jq -rR 'fromjson? | select(.k == "query-begin") | [.sess, (.v.query | gsub("\\s+"; " "))] | @tsv' |
      tail -n "${2:-30}"
    ;;
  stop)
    docker rm -f "$NAME" >/dev/null
    echo "removed $NAME"
    ;;
  *)
    sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
