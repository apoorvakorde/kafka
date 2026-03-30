#!/usr/bin/env bash
# ============================================================
# test-connection.sh – Smoke test for Kafka connectivity
#
# Runs four tests:
#   1. Admin can list topics (super-user, no ACL needed)
#   2. Producer can produce to a test topic
#   3. Consumer can consume from the test topic
#   4. Anonymous / wrong credentials are rejected
#
# Usage:
#   ./scripts/test-connection.sh
#
#   # Against a remote broker:
#   BOOTSTRAP=kafka.example.com:9092 ./scripts/test-connection.sh
# ============================================================
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"

ADMIN_CONFIG="${ADMIN_CONFIG:-config/client/admin.properties}"
PRODUCER_CONFIG="${PRODUCER_CONFIG:-config/client/producer.properties}"
CONSUMER_CONFIG="${CONSUMER_CONFIG:-config/client/consumer.properties}"

TEST_TOPIC="__connection-test-$(date +%s)"
TEST_MESSAGE="kafka-connection-test-$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
CONSUMER_GROUP="__test-group-$(date +%s)"

PASS=0
FAIL=0

# ── Helpers ─────────────────────────────────────────────────
log()  { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [test] $*"; }
pass() { log "✅  PASS – $*"; PASS=$(( PASS + 1 )); }
fail() { log "❌  FAIL – $*"; FAIL=$(( FAIL + 1 )); }

require_files() {
    for f in "${ADMIN_CONFIG}" "${PRODUCER_CONFIG}" "${CONSUMER_CONFIG}"; do
        [ -f "${f}" ] || { log "ERROR: config file not found: ${f}" >&2; exit 1; }
    done
}

cleanup() {
    "${KAFKA_HOME}/bin/kafka-topics.sh" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${ADMIN_CONFIG}" \
        --delete --topic "${TEST_TOPIC}" > /dev/null 2>&1 || true
}
trap cleanup EXIT

# ── Test 1: Admin connectivity ───────────────────────────────
test_admin() {
    log "Test 1: Admin connectivity (kafka-broker-api-versions) …"
    if "${KAFKA_HOME}/bin/kafka-broker-api-versions.sh" \
           --bootstrap-server "${BOOTSTRAP}" \
           --command-config "${ADMIN_CONFIG}" > /dev/null 2>&1; then
        pass "Admin authenticated and broker responded."
    else
        fail "Admin could not connect to broker."
    fi
}

# ── Test 2: Producer ─────────────────────────────────────────
test_producer() {
    log "Test 2: Producer – creating topic '${TEST_TOPIC}' and producing …"

    # First grant ACLs if admin can manage them
    "${KAFKA_HOME}/bin/kafka-topics.sh" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${ADMIN_CONFIG}" \
        --create --topic "${TEST_TOPIC}" \
        --partitions 1 --replication-factor 1 \
        --if-not-exists > /dev/null 2>&1 || true

    # Grant producer ACL on the test topic
    "${KAFKA_HOME}/bin/kafka-acls.sh" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${ADMIN_CONFIG}" \
        --add \
        --allow-principal "User:$(awk -F'"' '/username=/{print $2; exit}' "${PRODUCER_CONFIG}")" \
        --operation Write --operation Describe --operation Create \
        --topic "${TEST_TOPIC}" > /dev/null 2>&1 || true

    if echo "${TEST_MESSAGE}" | \
           timeout 10 "${KAFKA_HOME}/bin/kafka-console-producer.sh" \
               --bootstrap-server "${BOOTSTRAP}" \
               --producer.config "${PRODUCER_CONFIG}" \
               --topic "${TEST_TOPIC}" > /dev/null 2>&1; then
        pass "Producer sent message to '${TEST_TOPIC}'."
    else
        fail "Producer could not send to '${TEST_TOPIC}'."
    fi
}

# ── Test 3: Consumer ─────────────────────────────────────────
test_consumer() {
    log "Test 3: Consumer – consuming from '${TEST_TOPIC}' …"

    local consumer_user
    consumer_user=$(awk -F'"' '/username=/{print $2; exit}' "${CONSUMER_CONFIG}")

    # Grant consumer ACL on the test topic
    "${KAFKA_HOME}/bin/kafka-acls.sh" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${ADMIN_CONFIG}" \
        --add \
        --allow-principal "User:${consumer_user}" \
        --operation Read --operation Describe \
        --topic "${TEST_TOPIC}" > /dev/null 2>&1 || true

    "${KAFKA_HOME}/bin/kafka-acls.sh" \
        --bootstrap-server "${BOOTSTRAP}" \
        --command-config "${ADMIN_CONFIG}" \
        --add \
        --allow-principal "User:${consumer_user}" \
        --operation Read \
        --group "${CONSUMER_GROUP}" > /dev/null 2>&1 || true

    local received
    received=$(timeout 15 "${KAFKA_HOME}/bin/kafka-console-consumer.sh" \
                   --bootstrap-server "${BOOTSTRAP}" \
                   --consumer.config "${CONSUMER_CONFIG}" \
                   --topic "${TEST_TOPIC}" \
                   --group "${CONSUMER_GROUP}" \
                   --from-beginning \
                   --max-messages 1 \
                   --timeout-ms 10000 2>/dev/null || true)

    if echo "${received}" | grep -q "${TEST_MESSAGE}"; then
        pass "Consumer received the expected test message."
    else
        fail "Consumer did not receive the test message (got: '${received}')."
    fi
}

# ── Test 4: Unauthorised access is rejected ───────────────────
test_unauthorized() {
    log "Test 4: Unauthorised client is rejected …"
    local bad_config
    bad_config=$(mktemp "${TMPDIR:-/tmp}/bad-client-XXXXXX.properties")
    cat > "${bad_config}" <<'EOF'
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="nobody" \
  password="wrong-password";
EOF
    if "${KAFKA_HOME}/bin/kafka-broker-api-versions.sh" \
           --bootstrap-server "${BOOTSTRAP}" \
           --command-config "${bad_config}" > /dev/null 2>&1; then
        fail "Broker accepted invalid credentials (expected rejection)."
    else
        pass "Broker correctly rejected invalid credentials."
    fi
    rm -f "${bad_config}"
}

# ── Summary ─────────────────────────────────────────────────
print_summary() {
    echo ""
    log "========================================================"
    log "Test summary:  ${PASS} passed,  ${FAIL} failed"
    log "========================================================"
    [ "${FAIL}" -eq 0 ] || exit 1
}

# ── Main ─────────────────────────────────────────────────────
main() {
    require_files
    test_admin
    test_producer
    test_consumer
    test_unauthorized
    print_summary
}

main "$@"
