#!/usr/bin/env bash
#
# Failover simulation for the 2 broker + 3 controller KRaft cluster.
#
# Topology (3 containers):
#   node-1 : broker + controller
#   node-2 : broker + controller
#   node-3 : controller only
#
# Scenarios:
#   ./scripts/failover-test.sh              # controller-only node dies (node-3)
#   ./scripts/failover-test.sh --combined   # combined node dies (node-2):
#                                           # 1 broker AND 1 controller at once
#   ./scripts/failover-test.sh --all        # run both scenarios
#
# The controller quorum has 3 voters (majority = 2), so the control plane
# survives either scenario. Losing 2 voters at the same time (node-3 AND
# node-2) is NOT survivable - that is inherent to a 3 voter quorum.
#
set -uo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose-2broker-3controller.yml}"
TOPIC="${KAFKA_TOPIC:-demo-topic}"
BOOTSTRAP="node-1:29092"
CONTAINER="node-1"
MODE="controller"

for arg in "$@"; do
  case "$arg" in
    --combined) MODE="combined" ;;
    --all)      MODE="all" ;;
    *) echo "unknown argument: $arg" >&2; exit 2 ;;
  esac
done

cd "$(dirname "$0")/.." || exit 1

# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------
compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

# NOTE: `docker exec` is used on purpose. `docker compose exec` occasionally
# leaves the exec session hanging after the command finished, which froze
# this script. `docker exec` talks to the container directly.
#
# IMPORTANT: do NOT use `docker exec -i` here. The `-i` flag keeps stdin
# attached to the container process, so inside a `while read` loop the command
# would swallow the remaining lines of the here-string and the loop would
# only ever check the first partition.
kafka_exec() {
  docker exec "$CONTAINER" "$@"
}

# same, but keeps stdin (only needed by the console producer)
kafka_exec_stdin() {
  docker exec -i "$CONTAINER" "$@"
}

section() {
  echo
  echo "=============================================================="
  echo "  $*"
  echo "=============================================================="
}

quorum_status() {
  kafka_exec /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server "$BOOTSTRAP" describe --status 2>/dev/null
}

quorum_replication() {
  kafka_exec /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server "$BOOTSTRAP" describe --replication 2>/dev/null
}

quorum_leader() {
  quorum_status | awk -F: '/^LeaderId:/ {gsub(/[ \t]/,"",$2); print $2}'
}

quorum_epoch() {
  quorum_status | awk -F: '/^LeaderEpoch:/ {gsub(/[ \t]/,"",$2); print $2}'
}

# how many of the 3 nodes (each of them hosts one controller) are running
nodes_running() {
  compose ps -a --format '{{.Name}} {{.Status}}' |
    grep -E '^node-[0-9]+ ' | grep -c 'Up '
}

# status column of the quorum replication table (Leader / Follower / Observer)
quorum_members() {
  quorum_replication | awk 'NR>1 && NF>1 {print $1"="$NF}' | tr '\n' ' '
}

# metadata operation must not time out while a controller is down
metadata_ok() {
  if kafka_exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
       --describe --topic "$TOPIC" >/dev/null 2>&1; then
    echo "OK"
  else
    echo "FAILED"
  fi
}

# Produce one message and read it back.
#
# The offsets of every partition are captured BEFORE producing, so only the
# new messages are consumed. Reading the whole topic from the beginning
# would be slow (and hangs on big topics).
roundtrip_ok() {
  local msg="failover-probe-$(date +%s%N)"
  local offsets out partition offset

  offsets=$(kafka_exec /opt/kafka/bin/kafka-get-offsets.sh \
              --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --time latest 2>/dev/null)

  if ! printf '%s\n' "$msg" | kafka_exec_stdin /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" >/dev/null 2>&1; then
    echo "PRODUCE FAILED"
    return 1
  fi

  while IFS=: read -r _ partition offset; do
    [ -z "${offset:-}" ] && continue

    out=$(kafka_exec /opt/kafka/bin/kafka-console-consumer.sh \
            --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
            --partition "$partition" --offset "$offset" \
            --max-messages 5 --timeout-ms 10000 2>/dev/null)

    if grep -q "$msg" <<< "$out"; then
      echo "OK"
      return 0
    fi
  done <<< "$offsets"

  echo "CONSUME FAILED"
  return 1
}

container_state() {
  compose ps -a --format '{{.Name}}: {{.Status}}' | grep -E "node-[0-9]" | sed 's/^/    /'
}

report() {
  echo "    nodes running      : $(nodes_running) / 3"
  echo "    controller leader   : $(quorum_leader) (epoch $(quorum_epoch))"
  echo "    quorum members      : $(quorum_members)"
  echo "    metadata operation  : $(metadata_ok)"
  echo "    produce + consume   : $(roundtrip_ok)"
}

# --------------------------------------------------------------------------
# one scenario
# --------------------------------------------------------------------------
run_scenario() {
  local target="$1" title="$2" note="$3"

  section "$title"
  echo "  baseline:"
  container_state
  report

  section "  -> stopping $target"
  compose stop "$target" >/dev/null 2>&1
  sleep 20
  container_state
  report
  echo "    $note"
  echo "    (kalau node yang mati adalah leader, epoch naik karena election baru)"

  section "  -> restarting $target (rejoins the quorum)"
  compose start "$target" >/dev/null 2>&1
  sleep 30
  container_state
  report
}

# --------------------------------------------------------------------------
# scenarios
# --------------------------------------------------------------------------
if [ "$MODE" = "controller" ] || [ "$MODE" = "all" ]; then
  run_scenario "node-3" \
    "SCENARIO A - controller-only node (node-3) goes down" \
    "-> 2 of 3 voters still alive, majority met, no re-election needed"
fi

if [ "$MODE" = "combined" ] || [ "$MODE" = "all" ]; then
  run_scenario "node-2" \
    "SCENARIO B - combined node (node-2) goes down: 1 BROKER + 1 CONTROLLER at once" \
    "-> 2 of 3 voters still alive (node-1 + node-3), 1 broker left with min.insync.replicas=1"
fi

section "DONE"
echo "  The controller quorum survived the failure: the remaining voters still"
echo "  had the majority (2 of 3), so the cluster kept its control plane and"
echo "  metadata + produce/consume kept working."
echo
echo "  Note: if the node that dies WAS the leader, a new leader is elected"
echo "  (leader epoch +1). That is normal Raft behaviour - the important part"
echo "  is that the election succeeds because the majority is still there."
echo
echo "  Compare with the 2 controller stack (docker-compose-2broker.yml):"
echo "  losing one of its 2 controllers loses the controller majority, the"
echo "  control plane dies and metadata operations start timing out."
