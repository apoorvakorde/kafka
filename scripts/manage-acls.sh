#!/usr/bin/env bash
# ============================================================
# manage-acls.sh – Manage Kafka ACLs (add / list / remove)
#
# Wraps kafka-acls.sh with common patterns and a simple CLI.
#
# Usage:
#   ./scripts/manage-acls.sh list
#   ./scripts/manage-acls.sh grant-producer <user> <topic> [topic2 …]
#   ./scripts/manage-acls.sh grant-consumer <user> <group> <topic> [topic2 …]
#   ./scripts/manage-acls.sh grant-admin    <user>
#   ./scripts/manage-acls.sh revoke-producer <user> <topic> [topic2 …]
#   ./scripts/manage-acls.sh revoke-consumer <user> <group> <topic> [topic2 …]
#   ./scripts/manage-acls.sh describe-topic <topic>
# ============================================================
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
COMMAND_CONFIG="${COMMAND_CONFIG:-config/client/admin.properties}"

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_ACLS="${KAFKA_HOME}/bin/kafka-acls.sh"

# ── Helpers ─────────────────────────────────────────────────
log()   { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [manage-acls] $*"; }
acls()  { "${KAFKA_ACLS}" \
              --bootstrap-server "${BOOTSTRAP}" \
              --command-config "${COMMAND_CONFIG}" \
              "$@"; }

usage() {
    cat >&2 <<'EOF'
Usage:
  manage-acls.sh list
  manage-acls.sh grant-producer  <user> <topic> [topic2 …]
  manage-acls.sh grant-consumer  <user> <consumer-group> <topic> [topic2 …]
  manage-acls.sh grant-admin     <user>
  manage-acls.sh revoke-producer <user> <topic> [topic2 …]
  manage-acls.sh revoke-consumer <user> <consumer-group> <topic> [topic2 …]
  manage-acls.sh describe-topic  <topic>

Environment:
  BOOTSTRAP       Broker address (default: localhost:9092)
  COMMAND_CONFIG  Admin client properties file
                  (default: config/client/admin.properties)
EOF
    exit 1
}

# ── Commands ─────────────────────────────────────────────────
cmd_list() {
    log "Listing all ACLs …"
    acls --list
}

cmd_grant_producer() {
    local user="$1"; shift
    local topics=("$@")
    for topic in "${topics[@]}"; do
        log "Granting producer ACLs → User:${user} on topic '${topic}'"
        acls --add \
            --allow-principal "User:${user}" \
            --operation Write --operation Describe --operation Create \
            --topic "${topic}"
    done
}

cmd_grant_consumer() {
    local user="$1"
    local group="$2"; shift 2
    local topics=("$@")
    for topic in "${topics[@]}"; do
        log "Granting consumer ACLs → User:${user} on topic '${topic}'"
        acls --add \
            --allow-principal "User:${user}" \
            --operation Read --operation Describe \
            --topic "${topic}"
    done
    log "Granting consumer group ACL → User:${user} on group '${group}'"
    acls --add \
        --allow-principal "User:${user}" \
        --operation Read \
        --group "${group}"
}

cmd_grant_admin() {
    local user="$1"
    log "Granting cluster admin ACLs → User:${user}"
    acls --add \
        --allow-principal "User:${user}" \
        --operation All \
        --cluster
    acls --add \
        --allow-principal "User:${user}" \
        --operation All \
        --topic '*'
    acls --add \
        --allow-principal "User:${user}" \
        --operation All \
        --group '*'
}

cmd_revoke_producer() {
    local user="$1"; shift
    local topics=("$@")
    for topic in "${topics[@]}"; do
        log "Revoking producer ACLs ← User:${user} on topic '${topic}'"
        acls --remove --force \
            --allow-principal "User:${user}" \
            --operation Write --operation Describe --operation Create \
            --topic "${topic}"
    done
}

cmd_revoke_consumer() {
    local user="$1"
    local group="$2"; shift 2
    local topics=("$@")
    for topic in "${topics[@]}"; do
        log "Revoking consumer ACLs ← User:${user} on topic '${topic}'"
        acls --remove --force \
            --allow-principal "User:${user}" \
            --operation Read --operation Describe \
            --topic "${topic}"
    done
    log "Revoking consumer group ACL ← User:${user} on group '${group}'"
    acls --remove --force \
        --allow-principal "User:${user}" \
        --operation Read \
        --group "${group}"
}

cmd_describe_topic() {
    local topic="$1"
    log "ACLs for topic '${topic}':"
    acls --list --topic "${topic}"
}

# ── Main ─────────────────────────────────────────────────────
main() {
    [ -f "${COMMAND_CONFIG}" ] || {
        log "ERROR: client config not found: ${COMMAND_CONFIG}" >&2; exit 1
    }
    [ "$#" -ge 1 ] || usage

    local cmd="$1"; shift
    case "${cmd}" in
        list)             cmd_list ;;
        grant-producer)   [ "$#" -ge 2 ] || usage; cmd_grant_producer  "$@" ;;
        grant-consumer)   [ "$#" -ge 3 ] || usage; cmd_grant_consumer  "$@" ;;
        grant-admin)      [ "$#" -ge 1 ] || usage; cmd_grant_admin     "$@" ;;
        revoke-producer)  [ "$#" -ge 2 ] || usage; cmd_revoke_producer "$@" ;;
        revoke-consumer)  [ "$#" -ge 3 ] || usage; cmd_revoke_consumer "$@" ;;
        describe-topic)   [ "$#" -ge 1 ] || usage; cmd_describe_topic  "$@" ;;
        *)                log "ERROR: Unknown command '${cmd}'"; usage ;;
    esac
}

main "$@"
