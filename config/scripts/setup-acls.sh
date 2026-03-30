#!/usr/bin/env bash
# ============================================================
# setup-acls.sh – Bootstrap initial ACL rules
#
# Run this once after the broker is healthy, OR mount it as
# a one-shot Docker service / init container.
#
# What it does:
#   1. Grants the producer user: Write + Describe on its topics
#   2. Grants the consumer user: Read + Describe on its topics
#                                Read on its consumer group
#   3. Lists all configured ACLs at the end for verification
#
# Usage (from the host, against the running container):
#   docker exec kafka-broker /setup-acls.sh
#
# Or customise topics / groups via environment variables:
#   PRODUCER_TOPICS="orders,payments" \
#   CONSUMER_TOPICS="orders,payments" \
#   CONSUMER_GROUP="my-app-group" \
#   docker exec kafka-broker /setup-acls.sh
# ============================================================
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
ADMIN_CONFIG="/tmp/admin-client.properties"
BOOTSTRAP="localhost:9092"

ADMIN_USER="${KAFKA_ADMIN_USER:-admin}"
PRODUCER_USER="${KAFKA_PRODUCER_USER:-producer}"
CONSUMER_USER="${KAFKA_CONSUMER_USER:-consumer}"

# Comma-separated topic names for which ACLs are applied.
# Override these via env vars when calling the script.
PRODUCER_TOPICS="${PRODUCER_TOPICS:-}"
CONSUMER_TOPICS="${CONSUMER_TOPICS:-}"
CONSUMER_GROUP="${CONSUMER_GROUP:-*}"

# ── Helpers ─────────────────────────────────────────────────
log()  { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [setup-acls] $*"; }
acls() { "${KAFKA_HOME}/bin/kafka-acls.sh" \
             --bootstrap-server "${BOOTSTRAP}" \
             --command-config "${ADMIN_CONFIG}" \
             "$@"; }

# ── Wait for broker ─────────────────────────────────────────
wait_for_broker() {
    log "Waiting for broker to be ready …"
    local attempt=0
    until "${KAFKA_HOME}/bin/kafka-broker-api-versions.sh" \
              --bootstrap-server "${BOOTSTRAP}" \
              --command-config "${ADMIN_CONFIG}" > /dev/null 2>&1; do
        attempt=$(( attempt + 1 ))
        if [ "${attempt}" -gt 30 ]; then
            log "ERROR: broker not reachable after ${attempt} attempts." >&2
            exit 1
        fi
        log "  attempt ${attempt}/30 – sleeping 5 s …"
        sleep 5
    done
    log "Broker is ready."
}

# ── Grant producer ACLs ─────────────────────────────────────
# Producer needs: Write, Describe, Create on topics
grant_producer_acls() {
    local user="$1"; shift
    local topics=("$@")

    if [ "${#topics[@]}" -eq 0 ]; then
        log "No producer topics specified – skipping producer ACLs."
        return
    fi

    for topic in "${topics[@]}"; do
        log "Granting producer ACLs to User:${user} on topic '${topic}' …"
        acls --add \
            --allow-principal "User:${user}" \
            --operation Write \
            --operation Describe \
            --operation Create \
            --topic "${topic}"
    done
}

# ── Grant consumer ACLs ─────────────────────────────────────
# Consumer needs: Read, Describe on topics + Read on consumer group
grant_consumer_acls() {
    local user="$1"
    local group="$2"; shift 2
    local topics=("$@")

    if [ "${#topics[@]}" -eq 0 ]; then
        log "No consumer topics specified – skipping consumer ACLs."
        return
    fi

    for topic in "${topics[@]}"; do
        log "Granting consumer ACLs to User:${user} on topic '${topic}' …"
        acls --add \
            --allow-principal "User:${user}" \
            --operation Read \
            --operation Describe \
            --topic "${topic}"
    done

    log "Granting consumer group ACL to User:${user} on group '${group}' …"
    acls --add \
        --allow-principal "User:${user}" \
        --operation Read \
        --group "${group}"
}

# ── Grant admin describe ACLs ────────────────────────────────
# Admin is already a super.user so no topic-level ACLs are
# strictly necessary, but we add explicit Describe-All so the
# admin shows up in 'kafka-acls --list' for audit purposes.
grant_admin_acls() {
    local user="$1"
    log "Granting cluster-level admin Describe ACL to User:${user} …"
    acls --add \
        --allow-principal "User:${user}" \
        --operation Describe \
        --operation DescribeConfigs \
        --cluster
}

# ── Main ─────────────────────────────────────────────────────
main() {
    [ -f "${ADMIN_CONFIG}" ] || {
        log "ERROR: Admin client config not found at ${ADMIN_CONFIG}." >&2
        log "       Is the broker entrypoint running?" >&2
        exit 1
    }

    wait_for_broker

    # Convert comma-separated topic lists to arrays
    IFS=',' read -ra PTOPICS_RAW <<< "${PRODUCER_TOPICS}"
    IFS=',' read -ra CTOPICS_RAW <<< "${CONSUMER_TOPICS}"

    # Trim leading/trailing whitespace from topic names using xargs
    PTOPICS=()
    for t in "${PTOPICS_RAW[@]}"; do
        trimmed=$(echo "${t}" | xargs)
        [ -n "${trimmed}" ] && PTOPICS+=("${trimmed}")
    done
    CTOPICS=()
    for t in "${CTOPICS_RAW[@]}"; do
        trimmed=$(echo "${t}" | xargs)
        [ -n "${trimmed}" ] && CTOPICS+=("${trimmed}")
    done

    grant_admin_acls    "${ADMIN_USER}"
    grant_producer_acls "${PRODUCER_USER}" "${PTOPICS[@]+"${PTOPICS[@]}"}"
    grant_consumer_acls "${CONSUMER_USER}" "${CONSUMER_GROUP}" "${CTOPICS[@]+"${CTOPICS[@]}"}"

    log ""
    log "========================================================"
    log "Current ACL summary:"
    log "========================================================"
    acls --list || true
}

main "$@"
