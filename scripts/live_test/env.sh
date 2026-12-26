# Source this for a live run: `. scripts/live_test/env.sh`. It defines g (yagds),
# r (the remote client, writes allowed only under /LiveTest) and c (compare)
# for the throwaway account's separate config. It never prints credentials.
# Required: YAGDS_LIVE_ACCOUNT, the address of a Google account you use only
# for testing, and YAGDS_LIVE_DIR, an empty folder for the run's config, base
# folder and logs. The remote client refuses to act on any other account.
if [ -z "${YAGDS_LIVE_ACCOUNT:-}" ] || [ -z "${YAGDS_LIVE_DIR:-}" ]; then
    echo "usage: YAGDS_LIVE_ACCOUNT=test-account@example.com YAGDS_LIVE_DIR=/path/to/run . scripts/live_test/env.sh" >&2
    return 1 2>/dev/null || exit 1
fi
RUN=$YAGDS_LIVE_DIR
ACC=$YAGDS_LIVE_ACCOUNT
REPO=$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../.." && pwd)
if env | grep -q '^YAGDS_TEST_MODE='; then echo "YAGDS_TEST_MODE is set: unset it for a live run" >&2; return 1 2>/dev/null || exit 1; fi
export XDG_DATA_HOME=$RUN/xdg-data XDG_CONFIG_HOME=$RUN/xdg-config
[ -f "$REPO/.env" ] && { set -a; . "$REPO/.env"; set +a; }
g() { ( cd "$REPO" && python -m yagds --config-dir "$RUN/config" --socket-path "$RUN/yagds.sock" "$@" ); }
r() { ( cd "$REPO" && python scripts/live_test/remote.py --config-dir "$RUN/config" --account "$ACC" --scope /LiveTest "$@" ); }
c() { ( cd "$REPO" && python scripts/live_test/compare.py --config-dir "$RUN/config" --account "$ACC" --base "$RUN/base" "$@" ); }
# w [SECONDS]: wait until the daemon reports SYNCED twice in a row (default limit 600 s).
w() { local lim=${1:-600} t=0 ok=0 s; while [ $t -lt $lim ]; do s=$(g status 2>/dev/null | tail -1); if [ "$s" = "Sync status: SYNCED" ]; then ok=$((ok+1)); [ $ok -ge 2 ] && { echo "synced after ${t}s"; return 0; }; else ok=0; fi; sleep 3; t=$((t+3)); done; echo "NOT synced after ${lim}s: $s"; return 1; }
