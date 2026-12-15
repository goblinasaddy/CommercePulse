# CommercePulse — M3.1 Apache Kafka Infrastructure (KRaft Mode)

> **Service:** `kafka` (`commercepulse-kafka`) using `apache/kafka:3.9.0`  
> **Compose File:** [docker-compose.yml](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/docker/docker-compose.yml)  
> **Environment Template:** [.env.example](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/.env.example)

---

## 1. Kafka Architecture & Why KRaft Mode

CommercePulse runs a **single-node Apache Kafka 3.9.0 broker + controller** in **KRaft (Kafka Raft) mode** (`KAFKA_PROCESS_ROLES: broker,controller`) without ZooKeeper.

Why KRaft mode was selected:
- **Zero ZooKeeper Dependency:** Eliminates an extra stateful service, reduces container memory/startup overhead, and removes ZooKeeper-specific failure modes.
- **Production Alignment:** ZooKeeper is deprecated/removed in modern Kafka (4.0+); KRaft is the standard metadata consensus architecture.
- **Unified Metadata & Fast Failover:** Cluster metadata is stored in an internal Raft-replicated `__cluster_metadata` log inside `/var/lib/kafka/data`.
- **Production-Conscious Defaults:** `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` prevents accidental topic creation from typos, and `KAFKA_LOG_RETENTION_HOURS=168` enforces a 7-day retention window.

---

## 2. Docker Service Configuration & Environment Variables

| Variable | Default in Compose | Purpose |
| --- | --- | --- |
| `KAFKA_NODE_ID` | `1` | Unique node ID in the KRaft quorum. |
| `KAFKA_PORT` | `9092` | Host-mapped external listener port. |
| `KAFKA_EXTERNAL_HOST` | `localhost` | Hostname advertised to host-machine clients. |
| `KAFKA_CLUSTER_ID` | `MkU3OEVBNTcwNTJENDM2Qk` | 22-char base64 UUID identifying the KRaft cluster. |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Requires explicit topic creation. |
| `KAFKA_LOG_RETENTION_HOURS` | `168` | Topic log retention (7 days). |

---

## 3. Ports & Dual-Listener Networking

| Listener | Bind Address | Advertised Address | Exposed to Host? | Audience |
| --- | --- | --- | --- | --- |
| `INTERNAL` | `:29092` | `kafka:29092` | No | Other Docker Compose containers (`docker_default` network). |
| `EXTERNAL` | `:9092` | `localhost:9092` | Yes (`9092:9092`) | Python producers/consumers running on the host machine. |
| `CONTROLLER` | `:9093` | `1@kafka:9093` | No | Internal KRaft controller quorum. |

---

## 4. Persistent Storage

Kafka commit logs and KRaft metadata are persisted in the named Docker volume `kafka_data` mounted at `/var/lib/kafka/data`, alongside `postgres_data` and `minio_data`.

---

## 5. Startup & Shutdown Commands

```bash
# Start PostgreSQL, MinIO, and Kafka (waits for Kafka healthcheck)
docker compose -f docker/docker-compose.yml up -d --wait

# Check container health and ports
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

# Stop services without deleting persistent volumes
docker compose -f docker/docker-compose.yml down
```

*(Never pass `-v` to `docker compose down` unless you intentionally want to wipe `postgres_data`, `minio_data`, and `kafka_data`.)*

---

## 6. Connectivity Verification Commands

```bash
# 1. Verify internal Docker-network reachability from another container
docker run --rm --network docker_default apache/kafka:3.9.0 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092

# 2. Create a test topic
docker exec commercepulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic m3-connectivity-test --partitions 1 --replication-factor 1

# 3. Produce a test message via external listener (localhost:9092)
echo "commercepulse-m3-ping-ok" | docker exec -i commercepulse-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic m3-connectivity-test

# 4. Consume the test message via external listener (localhost:9092)
docker exec commercepulse-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic m3-connectivity-test --from-beginning --max-messages 1 --timeout-ms 10000

# 5. Clean up test topic
docker exec commercepulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --delete --topic m3-connectivity-test
```

---

## 7. Common Troubleshooting

1. **Host client fails to connect after receiving metadata:** Ensure `KAFKA_ADVERTISED_LISTENERS` advertises `EXTERNAL://localhost:9092` (not `kafka:29092`) for host clients, and `INTERNAL://kafka:29092` for Docker-network clients.
2. **Topic creation fails on produce (`UNKNOWN_TOPIC_OR_PARTITION`):** Expected when `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`; create topics explicitly with `kafka-topics.sh --create`.
3. **Healthcheck stays `starting` on first boot:** Allow `start_period: 25s` for KRaft storage formatting and broker startup; inspect logs with `docker logs commercepulse-kafka`.
4. **Port `9092` already in use:** Override `KAFKA_PORT` in `.env` (e.g., `KAFKA_PORT=9094`).
