#!/usr/bin/env bash
# Read local task inputs. No signatures, catalog, review cursor or external checkpoint.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/factory_python.sh"

factory_load_context() {
  local run="${1:?run required}" runs="${2:?runs directory required}"
  local d values_file socket_dir explicit_claude=""
  FACTORY_RUN_AGENT_BIN=""
  d="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
  values_file="$(mktemp "${TMPDIR:-/tmp}/factory-context.XXXXXX")" || return
  PYTHONPATH="$d/.." "$FACTORY_PYTHON" -P -m harness.run_record context --run "$run" --runs "$runs" ${3:+"$3"} > "$values_file" || {
    rm -f "$values_file"; return 70;
  }
  { IFS= read -r -d '' FACTORY_CONTROL_ROOT && IFS= read -r -d '' FACTORY_WORKDIR &&
    IFS= read -r -d '' FACTORY_BASE_COMMIT && IFS= read -r -d '' FACTORY_BASE_TREE &&
    IFS= read -r -d '' FACTORY_SOURCE_DIGEST && IFS= read -r -d '' FACTORY_TMUX_SOCKET &&
    IFS= read -r -d '' FACTORY_LOG && IFS= read -r -d '' socket_dir && {
      [ -z "${3:-}" ] || {
        IFS= read -r -d '' FACTORY_RUN_AGENT_BIN && IFS= read -r -d '' explicit_claude
      }
    }; } < "$values_file" || { rm -f "$values_file"; return 70; }
  rm -f "$values_file"
  if [ -n "$FACTORY_RUN_AGENT_BIN" ]; then export PATH="$FACTORY_RUN_AGENT_BIN:$PATH"; fi
  if [ -n "$explicit_claude" ]; then export FACTORY_CLAUDE_LAUNCHER="$explicit_claude"; fi
  if [ -n "$socket_dir" ]; then export TMUX_TMPDIR="$socket_dir"; fi
  FACTORY_RUNS_ROOT="$(dirname "$FACTORY_CONTROL_ROOT")"
  FACTORY_RUNS_DIR="$FACTORY_RUNS_ROOT"
  FACTORY_HARNESS_ROOT="$(dirname "$FACTORY_RUNS_ROOT")"
  FACTORY_HARNESS_META="$FACTORY_CONTROL_ROOT/harness.json"
  FACTORY_SOURCE_ROOT="$FACTORY_WORKDIR"
  # A generation is a budget ledger label, not a phase approval.
  FACTORY_GENERATION=0
  export FACTORY_CONTROL_ROOT FACTORY_WORKDIR FACTORY_BASE_COMMIT FACTORY_BASE_TREE
  export FACTORY_SOURCE_DIGEST FACTORY_TMUX_SOCKET FACTORY_LOG FACTORY_RUNS_ROOT
  export FACTORY_RUNS_DIR FACTORY_HARNESS_ROOT FACTORY_HARNESS_META FACTORY_SOURCE_ROOT FACTORY_GENERATION
}

factory_resolve_tmux() {
  # Pane launchers call this before constructing commands that will change cwd.
  local selected_tmux
  selected_tmux=$(type -P -- "${FACTORY_TMUX:-tmux}") || {
    echo "factory: FACTORY_TMUX executable is unavailable: ${FACTORY_TMUX:-tmux}" >&2
    return 69
  }
  case "$selected_tmux" in /*) ;; *) selected_tmux="$PWD/$selected_tmux" ;; esac
  FACTORY_TMUX=$selected_tmux
  export FACTORY_TMUX
}

# Every shell operation is addressed to this run's private server, including teardown.
tmux() { command "${FACTORY_TMUX:-tmux}" -L "${FACTORY_TMUX_SOCKET:?load the run before using tmux}" "$@"; }

# Certificate-trust paths (e.g. a TLS-inspecting network's CA bundle), opt-in with
# FACTORY_PASS_CA_CERTS=1: seats start from a rebuilt environment that otherwise drops them.
# The switch travels with them so every later seat and resume makes the same choice.
FACTORY_CA_VARS=(NODE_EXTRA_CA_CERTS SSL_CERT_FILE SSL_CERT_DIR REQUESTS_CA_BUNDLE CURL_CA_BUNDLE NIX_SSL_CERT_FILE)
factory_ca_env() {
  local var
  FACTORY_CA_ENV=()
  # Opt-in seat trust (harness/seat_trust.py) travels the same way.
  [ "${FACTORY_SEAT_TRUST:-}" != 1 ] || FACTORY_CA_ENV=(FACTORY_SEAT_TRUST=1)
  [ "${FACTORY_PASS_CA_CERTS:-}" = 1 ] || return 0
  FACTORY_CA_ENV+=(FACTORY_PASS_CA_CERTS=1)
  for var in "${FACTORY_CA_VARS[@]}"; do
    [ -z "${!var:-}" ] || FACTORY_CA_ENV+=("$var=${!var}")
  done
}

FACTORY_OTEL_VARS=(FACTORY_OTEL FACTORY_OTEL_ENDPOINT FACTORY_OTEL_HEADERS FACTORY_OTEL_USER_ID)
# Never a header value on a tmux argument: the tmux server keeps its first client's argv,
# readable by any local process. Lanes read ~/.harness/secrets/FACTORY_OTEL_HEADERS instead.
FACTORY_OTEL_TMUX_VARS=(FACTORY_OTEL FACTORY_OTEL_ENDPOINT FACTORY_OTEL_USER_ID)
factory_otel_env() {
  local var split="-i"
  FACTORY_OTEL_TMUX_ENV=()
  FACTORY_OTEL_ENV_PREFIX='exec env -i'
  # Telemetry off adds nothing: no -e for tmux before 3.2, no env -S.
  [ -n "${FACTORY_OTEL_ENDPOINT:-}" ] && [ "${FACTORY_OTEL:-}" != off ] || return 0
  for var in "${FACTORY_OTEL_TMUX_VARS[@]}"; do
    if [[ ${!var+x} ]]; then
      FACTORY_OTEL_TMUX_ENV+=(-e "$var=${!var}")
      split+=" $var=\${$var}"
    fi
  done
  # tmux passes the values separately, so its retained pane command contains only references.
  if [ "$split" != "-i" ]; then
    printf -v FACTORY_OTEL_ENV_PREFIX 'exec env -S %q' "$split"
  fi
}

factory_without_otel() (
  unset "${FACTORY_OTEL_VARS[@]}"
  "$@"
)

factory_seat_env() {
  local var
  for var in FACTORY_RUNS_DIR FACTORY_HARNESS_ROOT FACTORY_CONTROL_ROOT FACTORY_TMUX_SOCKET \
    FACTORY_LOG FACTORY_PYTHON FACTORY_HOME FACTORY_TMUX; do
    [ -z "${!var:-}" ] || printf ' %s=%q' "$var" "${!var}"
  done
  printf ' CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION=false'
}
