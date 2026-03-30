# ============================================================
# Kafka on Ubuntu 24.04 (Noble Numbat)
# KRaft mode – no ZooKeeper required
# ============================================================
FROM ubuntu:24.04

# ---------- Build arguments ----------
ARG KAFKA_VERSION=3.7.0
ARG SCALA_VERSION=2.13
ARG KAFKA_DOWNLOAD_BASE=https://downloads.apache.org/kafka

# ---------- OS dependencies ----------
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-21-jdk-headless \
        wget \
        curl \
        netcat-openbsd \
        tini \
        ca-certificates \
        bash && \
    rm -rf /var/lib/apt/lists/*

# ---------- Environment ----------
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV KAFKA_VERSION=${KAFKA_VERSION}
ENV SCALA_VERSION=${SCALA_VERSION}
ENV KAFKA_HOME=/opt/kafka
ENV PATH=${PATH}:${KAFKA_HOME}/bin

# ---------- Download & verify Kafka ----------
RUN set -eux; \
    KAFKA_TGZ="kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"; \
    wget -q "${KAFKA_DOWNLOAD_BASE}/${KAFKA_VERSION}/${KAFKA_TGZ}" \
         -O "/tmp/${KAFKA_TGZ}"; \
    wget -q "${KAFKA_DOWNLOAD_BASE}/${KAFKA_VERSION}/${KAFKA_TGZ}.sha512" \
         -O "/tmp/${KAFKA_TGZ}.sha512"; \
    # Verify checksum (Apache distributes "<hash>  <filename>" format)
    cd /tmp && sha512sum -c "${KAFKA_TGZ}.sha512"; \
    mkdir -p "${KAFKA_HOME}"; \
    tar -xzf "/tmp/${KAFKA_TGZ}" -C "${KAFKA_HOME}" --strip-components=1; \
    rm -f "/tmp/${KAFKA_TGZ}" "/tmp/${KAFKA_TGZ}.sha512"

# ---------- Non-root user ----------
RUN groupadd --gid 1000 kafka && \
    useradd --uid 1000 --gid kafka --shell /bin/bash --create-home kafka

# ---------- Runtime directories ----------
RUN mkdir -p /var/kafka/data /var/kafka/logs && \
    chown -R kafka:kafka /var/kafka "${KAFKA_HOME}"

# ---------- Copy scripts ----------
COPY --chown=kafka:kafka config/scripts/entrypoint.sh  /entrypoint.sh
COPY --chown=kafka:kafka config/scripts/healthcheck.sh /healthcheck.sh
COPY --chown=kafka:kafka config/scripts/setup-acls.sh  /setup-acls.sh

RUN chmod +x /entrypoint.sh /healthcheck.sh /setup-acls.sh

USER kafka
WORKDIR ${KAFKA_HOME}

# 9092 = client (SASL_PLAINTEXT)
# 9093 = KRaft controller (PLAINTEXT, internal)
# 9094 = inter-broker (PLAINTEXT, internal)
EXPOSE 9092 9093 9094

HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=5 \
    CMD ["/healthcheck.sh"]

ENTRYPOINT ["/usr/bin/tini", "--", "/entrypoint.sh"]
