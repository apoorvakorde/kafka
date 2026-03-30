#!/usr/bin/env bash
# ============================================================
# add-user.sh – Dynamically add a SCRAM-SHA-512 user to Kafka
#
# SCRAM credentials are stored in the Kafka metadata log
# (no restart required).
#
# Usage:
#   ./scripts/add-user.sh <username> <password>
#
# Examples:
#   # Add a new application user
#   ./scripts/add-user.sh myapp myapp-secret
#
#   # Update an existing user's password
#   ./scripts/add-user.sh producer new-producer-secret
# ============================================================
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
COMMAND_CONFIG="${COMMAND_CONFIG:-config/client/admin.properties}"

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_CONFIGS="${KAFKA_HOME}/bin/kafka-configs.sh"

log() { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [add-user] $*"; }

usage() {
    echo "Usage: $0 <username> <password>" >&2
    echo "  BOOTSTRAP      Broker address (default: localhost:9092)" >&2
    echo "  COMMAND_CONFIG Admin client properties (default: config/client/admin.properties)" >&2
    exit 1
}

main() {
    [ "$#" -eq 2 ] || usage
    local username="$1"
    local password="$2"

    [ -f "${COMMAND_CONFIG}" ] || {
        log "ERROR: client config not found: ${COMMAND_CONFIG}" >&2; exit 1
    }

    log "Adding/updating SCRAM-SHA-512 credentials for user '${username}' …"
    "${KAFKA_CONFIGS}" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${COMMAND_CONFIG}" \
        --alter \
        --entity-type users \
        --entity-name "${username}" \
        --add-config "SCRAM-SHA-512=[iterations=8192,password=${password}]"

    log "User '${username}' credentials updated successfully."
    log ""
    log "Next steps:"
    log "  • Grant ACLs:  ./scripts/manage-acls.sh grant-producer ${username} <topic>"
    log "  • Or:          ./scripts/manage-acls.sh grant-consumer ${username} <group> <topic>"
}

main "$@"
