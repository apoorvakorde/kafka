# Kafka on Docker – Single-node (KRaft + SASL + ACLs)

Production-ready single-node Apache Kafka deployment on **Ubuntu 24.04**, built with **KRaft** mode (no ZooKeeper), **SASL/SCRAM-SHA-512** authentication, and **ACL** authorisation.  The design is structured for straightforward extension to a [multi-node cluster](#multi-node-setup).

---

## Contents

- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Configuration Reference](#configuration-reference)
- [Authentication](#authentication)
- [ACL Management](#acl-management)
- [Utility Scripts](#utility-scripts)
- [Multi-node Setup](#multi-node-setup)
- [Upgrading from Single-node to Multi-node](#upgrading)
- [Monitoring with Kafka UI](#monitoring-with-kafka-ui)
- [Security Notes](#security-notes)
- [Troubleshooting](#troubleshooting)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Docker network: kafka-network                              │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  kafka-broker  (ubuntu:24.04 + Kafka 3.7.0 KRaft)   │   │
│  │                                                     │   │
│  │  :9092 CLIENT     ←── SASL_PLAINTEXT (clients)      │   │
│  │  :9093 CONTROLLER ←── PLAINTEXT  (KRaft, internal)  │   │
│  │  :9094 BROKER     ←── PLAINTEXT  (inter-broker,     │   │
│  │                                   internal)         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌───────────────┐                                          │
│  │  kafka-ui     │ ← optional web UI on :8080              │
│  └───────────────┘                                          │
└─────────────────────────────────────────────────────────────┘
        ↑
        │  host port 9092  (SASL_PLAINTEXT)
        │
  external clients (producers / consumers)
```

### Key design choices

| Choice | Rationale |
|--------|-----------|
| **KRaft mode** (no ZooKeeper) | Simplified ops, fewer moving parts, Kafka 3.3+ stable |
| **SASL/SCRAM-SHA-512** | Credentials stored in the metadata log, no static files, dynamic rotation |
| **PLAINTEXT** inter-broker (single-node) | Docker-internal only, never exposed; swap to SASL for multi-node |
| **StandardAuthorizer** + ACLs | Fine-grained per-topic / per-group access control |
| **Non-root container** (uid 1000) | Principle of least privilege |
| **`--add-scram` at format time** | Bootstraps SCRAM users before the broker starts (Kafka 3.3+) |

---

## Prerequisites

| Requirement | Version |
|-------------|---------|
| Docker Engine | 24+ |
| Docker Compose plugin | 2.20+ |
| Bash | 4+ (scripts) |

---

## Quick Start

### 1. Clone & configure

```bash
cp .env.example .env
```

Edit `.env` and set:

```dotenv
# Generate a cluster ID (run once, then keep the value permanently)
# Option A – Python (no extra dependencies):
KAFKA_CLUSTER_ID=$(python3 -c "import uuid,base64; print(base64.urlsafe_b64encode(uuid.uuid4().bytes).rstrip(b'=').decode())")

# Option B – using the built Kafka image (after running: docker compose build):
# KAFKA_CLUSTER_ID=$(docker run --rm kafka-ubuntu24:3.7.0 kafka-storage.sh random-uuid)

# Strong passwords
KAFKA_ADMIN_PASSWORD=my-admin-secret
KAFKA_INTER_BROKER_PASSWORD=my-broker-secret
KAFKA_PRODUCER_PASSWORD=my-producer-secret
KAFKA_CONSUMER_PASSWORD=my-consumer-secret
```

> ⚠️ **Never commit `.env`** – it is in `.gitignore` by default.

### 2. Build and start

```bash
docker compose up --build -d
```

The broker prints startup logs to Docker; wait for the health check to turn green:

```bash
docker compose ps        # Status → healthy
docker compose logs -f kafka
```

### 3. Verify connectivity

Fill in the passwords in the example client configs, then run the smoke test:

```bash
# Copy and edit client configs (fill in passwords from .env)
cp config/client/admin.properties    /tmp/admin.properties
cp config/client/producer.properties /tmp/producer.properties
cp config/client/consumer.properties /tmp/consumer.properties
# edit /tmp/*.properties and replace <*_PASSWORD> placeholders

ADMIN_CONFIG=/tmp/admin.properties \
PRODUCER_CONFIG=/tmp/producer.properties \
CONSUMER_CONFIG=/tmp/consumer.properties \
./scripts/test-connection.sh
```

Expected output:
```
✅  PASS – Admin authenticated and broker responded.
✅  PASS – Producer sent message to '__connection-test-…'.
✅  PASS – Consumer received the expected test message.
✅  PASS – Broker correctly rejected invalid credentials.

Test summary:  4 passed,  0 failed
```

---

## Configuration Reference

All broker settings are controlled through environment variables in `docker-compose.yml` (or your `.env` file).  The entrypoint generates `server.properties` at container start from these variables.

### Core variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_CLUSTER_ID` | *(required)* | Base64-encoded UUID for the KRaft cluster |
| `KAFKA_NODE_ID` | `1` | Broker/controller node ID (unique per node) |
| `KAFKA_ADVERTISED_HOST` | `localhost` | Hostname/IP clients use to connect |
| `KAFKA_CLIENT_PORT` | `9092` | Host port for the CLIENT listener |

### User variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_ADMIN_USER` | `admin` | Super-user name |
| `KAFKA_ADMIN_PASSWORD` | *(required)* | Super-user password |
| `KAFKA_INTER_BROKER_USER` | `broker` | Inter-broker service account |
| `KAFKA_INTER_BROKER_PASSWORD` | *(required)* | Inter-broker password |
| `KAFKA_PRODUCER_USER` | `producer` | Application producer |
| `KAFKA_PRODUCER_PASSWORD` | *(required)* | Producer password |
| `KAFKA_CONSUMER_USER` | `consumer` | Application consumer |
| `KAFKA_CONSUMER_PASSWORD` | *(required)* | Consumer password |

### Topic defaults

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_NUM_PARTITIONS` | `3` | Default partition count |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `1` | Replication factor (set to 3 for multi-node) |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` | Min ISR (set to 2 for multi-node) |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Disable implicit topic creation |
| `KAFKA_LOG_RETENTION_HOURS` | `168` | Retention (7 days) |

---

## Authentication

Authentication uses **SASL/SCRAM-SHA-512**.  Credentials are stored in the Kafka metadata log (not in static files) and can be updated without restarting the broker.

### Pre-created users (bootstrapped at format time)

These four users are created automatically on first run via `kafka-storage.sh --add-scram`:

| User | Role |
|------|------|
| `admin` | Super-user – full cluster access |
| `broker` | Inter-broker service account (also a super-user) |
| `producer` | Application producer – needs explicit ACLs per topic |
| `consumer` | Application consumer – needs explicit ACLs per topic/group |

### Adding a new user

```bash
# On the host (requires Kafka binaries or run via Docker exec)
./scripts/add-user.sh myapp myapp-secret-password

# Or exec into the container
docker exec kafka-broker \
    kafka-configs.sh \
    --bootstrap-server localhost:9092 \
    --command-config /tmp/admin-client.properties \
    --alter --entity-type users --entity-name myapp \
    --add-config 'SCRAM-SHA-512=[iterations=8192,password=myapp-secret]'
```

### Rotating a password

Use the same `add-user.sh` or `kafka-configs.sh --alter` command with the new password.  Existing sessions remain active until the client reconnects.

### Client connection string

```properties
bootstrap.servers=localhost:9092
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="myapp" \
  password="myapp-secret-password";
```

---

## ACL Management

ACLs are enforced by `StandardAuthorizer`.  `allow.everyone.if.no.acl.found=false` means **deny by default** – explicit ACLs are required for every non-super-user.

### Bootstrap ACLs after first start

```bash
# Apply ACLs for the producer and consumer users on specific topics
PRODUCER_TOPICS="orders,payments" \
CONSUMER_TOPICS="orders,payments" \
CONSUMER_GROUP="my-consumer-group" \
docker exec kafka-broker /setup-acls.sh
```

### Grant ACLs with the helper script

```bash
# Grant producer rights on a topic
./scripts/manage-acls.sh grant-producer producer orders payments

# Grant consumer rights on topics with a specific group
./scripts/manage-acls.sh grant-consumer consumer my-group orders payments

# Grant full admin rights to a user
./scripts/manage-acls.sh grant-admin monitoring-user

# List all ACLs
./scripts/manage-acls.sh list

# Revoke producer rights
./scripts/manage-acls.sh revoke-producer producer orders
```

### Common ACL patterns

| Use-case | Command |
|----------|---------|
| Read-only consumer | `grant-consumer <user> <group> <topic>` |
| Write-only producer | `grant-producer <user> <topic>` |
| Admin / monitoring | `grant-admin <user>` |
| Topic inspection | `describe-topic <topic>` |

### Raw kafka-acls.sh

```bash
docker exec kafka-broker kafka-acls.sh \
    --bootstrap-server localhost:9092 \
    --command-config /tmp/admin-client.properties \
    --list
```

---

## Utility Scripts

All scripts read `BOOTSTRAP` (default `localhost:9092`) and `COMMAND_CONFIG` (default `config/client/admin.properties`) from the environment.

### `scripts/create-topics.sh`

```bash
# Create one topic
./scripts/create-topics.sh orders

# Create multiple topics with custom settings
PARTITIONS=6 REPLICATION_FACTOR=1 \
TOPICS="orders payments notifications" \
./scripts/create-topics.sh
```

### `scripts/add-user.sh`

```bash
./scripts/add-user.sh newuser strongpassword
```

### `scripts/manage-acls.sh`

See [ACL Management](#acl-management) above.

### `scripts/test-connection.sh`

End-to-end smoke test (produce → consume, auth rejection).

---

## Multi-node Setup

The `docker-compose.multi-node.yml` file provisions a **3-broker KRaft cluster** (each node in combined controller + broker mode).

### Key differences from single-node

| Setting | Single-node | Multi-node |
|---------|-------------|------------|
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `1` | `3` |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` | `2` |
| `BROKER` listener protocol | `PLAINTEXT` | `SASL_PLAINTEXT` |
| `controller.quorum.voters` | `1@kafka:9093` | `1@kafka1:9093,2@kafka2:9093,3@kafka3:9093` |
| Host client ports | `9092` | `9192`, `9292`, `9392` |

### Start the multi-node cluster

```bash
# Update .env:
#   KAFKA_DEFAULT_REPLICATION_FACTOR=3
#   KAFKA_MIN_INSYNC_REPLICAS=2

docker compose -f docker-compose.multi-node.yml up --build -d
```

### Bootstrap servers for clients

```
localhost:9192,localhost:9292,localhost:9392
```

---

## Upgrading

To migrate from single-node to multi-node **without data loss**:

1. Stop the single-node cluster: `docker compose down` (keep the `kafka-data` volume).
2. Update `.env`: set `REPLICATION_FACTOR=3`, `MIN_ISR=2`.
3. Start the multi-node compose: `docker compose -f docker-compose.multi-node.yml up -d`.
4. The existing volume is attached to `kafka1`.  `kafka2` and `kafka3` will join as new nodes.
5. Re-assign existing topic partitions using `kafka-reassign-partitions.sh` to spread replicas.

---

## Monitoring with Kafka UI

Kafka UI is included as an optional service:

```bash
# Start with the UI
docker compose up -d

# Open in browser
open http://localhost:8080
```

The UI connects with admin credentials and provides:
- Topic management and message browsing
- Consumer group lag monitoring
- Broker configuration inspection
- ACL viewer

---

## Security Notes

| Topic | Notes |
|-------|-------|
| **TLS / SSL** | Not configured in this setup. For production, replace `SASL_PLAINTEXT` with `SASL_SSL` and add a certificate authority. |
| **PLAINTEXT inter-broker** | The `BROKER` and `CONTROLLER` listeners are never published to the Docker host and are accessible only within the `kafka-network` bridge. |
| **Secrets management** | Passwords are passed as Docker environment variables. For production, use Docker Secrets, HashiCorp Vault, or Kubernetes Secrets. |
| **SCRAM iterations** | Default is 8192 (Kafka default). Increase to 65536+ for higher security at the cost of login latency. |
| **Deny-by-default** | `allow.everyone.if.no.acl.found=false` ensures no implicit access. |
| **Super-users** | Keep the list minimal (`admin`, `broker`). Do not grant super-user status to application accounts. |
| **Password rotation** | Use `add-user.sh` or `kafka-configs.sh --alter` to rotate without restarting the broker. |

---

## Troubleshooting

### Broker fails to start

```bash
docker compose logs kafka
```

Common causes:
- `KAFKA_CLUSTER_ID` not set in `.env`
- Passwords not set (required variables cause startup failure)
- Port 9092 already in use on the host

### `LEADER_NOT_AVAILABLE` on first produce

The broker may still be electing a partition leader. Wait a few seconds and retry.

### Authentication failure

- Verify the password in your client `sasl.jaas.config` matches the value in `.env`.
- Check the username is correct (case-sensitive).
- Run `docker exec kafka-broker kafka-configs.sh --bootstrap-server localhost:9092 --command-config /tmp/admin-client.properties --describe --entity-type users` to list configured users.

### ACL denied

```bash
# Check what ACLs exist for a user/topic
./scripts/manage-acls.sh list

# Add missing ACLs
./scripts/manage-acls.sh grant-producer myuser my-topic
```

### Reset data (start fresh)

```bash
docker compose down -v   # removes volumes
docker compose up -d
```

---

## Directory Structure

```
.
├── .env.example                  # Template – copy to .env and fill in passwords
├── .gitignore
├── Dockerfile                    # Ubuntu 24.04 + Kafka 3.7.0 (non-root)
├── docker-compose.yml            # Single-node setup
├── docker-compose.multi-node.yml # 3-broker cluster (future extensibility)
├── config/
│   ├── client/
│   │   ├── admin.properties      # Admin client template
│   │   ├── producer.properties   # Producer client template
│   │   └── consumer.properties   # Consumer client template
│   └── scripts/
│       ├── entrypoint.sh         # Container init: generate config, format storage, start broker
│       ├── healthcheck.sh        # Docker HEALTHCHECK script
│       └── setup-acls.sh         # Bootstrap ACLs post-startup
└── scripts/
    ├── add-user.sh               # Add/rotate a SCRAM user
    ├── create-topics.sh          # Create topics with settings
    ├── manage-acls.sh            # Grant/revoke/list ACLs
    └── test-connection.sh        # End-to-end smoke test
```
