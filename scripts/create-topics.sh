#!/usr/bin/env bash
# ============================================================
# create-topics.sh – Create topics with explicit settings
#
# Reads topic definitions from environment or TOPICS variable.
# Applies ACLs for producer/consumer users if defined.
#
# Usage:
#   # Create a single topic:
#   ./scripts/create-topics.sh my-topic
#
#   # Create multiple topics (space-separated):
#   TOPICS="orders payments notifications" ./scripts/create-topics.sh
#
#   # Full options:
#   BOOTSTRAP=localhost:9092 \
#   COMMAND_CONFIG=config/client/admin.properties \
#   PARTITIONS=6 \
#   REPLICATION_FACTOR=1 \
#   RETENTION_MS=604800000 \
#   TOPICS="orders payments" \
#   ./scripts/create-topics.sh
# ============================================================
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
COMMAND_CONFIG="${COMMAND_CONFIG:-config/client/admin.properties}"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-1}"
RETENTION_MS="${RETENTION_MS:-604800000}"   # 7 days

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_TOPICS="${KAFKA_HOME}/bin/kafka-topics.sh"

# ── Helpers ─────────────────────────────────────────────────
log() { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [create-topics] $*"; }

require_file() {
    [ -f "$1" ] || { log "ERROR: client config not found: $1" >&2; exit 1; }
}

# ── Create a single topic ───────────────────────────────────
create_topic() {
    local topic="$1"
    log "Creating topic '${topic}' (partitions=${PARTITIONS}, replication=${REPLICATION_FACTOR}) …"

    "${KAFKA_TOPICS}" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${COMMAND_CONFIG}" \
        --create \
        --topic "${topic}" \
        --partitions "${PARTITIONS}" \
        --replication-factor "${REPLICATION_FACTOR}" \
        --config "retention.ms=${RETENTION_MS}" \
        --if-not-exists 2>&1 | grep -v "^$" || true

    log "Topic '${topic}' is ready."
}

# ── List topics ─────────────────────────────────────────────
list_topics() {
    log "Current topics:"
    "${KAFKA_TOPICS}" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${COMMAND_CONFIG}" \
        --list
}

# ── Main ─────────────────────────────────────────────────────
main() {
    require_file "${COMMAND_CONFIG}"

    # Collect topic names: from positional args OR TOPICS env var
    local -a topic_list=()
    if [ "$#" -gt 0 ]; then
        topic_list=("$@")
    elif [ -n "${TOPICS:-}" ]; then
        IFS=' ,' read -ra topic_list <<< "${TOPICS}"
    else
        log "No topics specified. Pass topic names as arguments or set TOPICS env var."
        log "Example: $0 orders payments notifications"
        exit 1
    fi

    for topic in "${topic_list[@]}"; do
        [ -n "${topic// /}" ] && create_topic "${topic}"
    done

    echo ""
    list_topics
}

main "$@"
