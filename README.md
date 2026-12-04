# KafkaDemo

Demo Kafka (KRaft) + Watermill producer/consumer (Go) + Kafka UI.

Tiga cluster tersedia:

| File                                  | Broker | Controller            | Host port          | Kafka UI         |
|---------------------------------------|--------|-----------------------|--------------------|------------------|
| `docker-compose.yml`                  | 3      | 3 (combined)          | 9092 / 9093 / 9094 | http://localhost:8080 |
| `docker-compose-2broker.yml`          | 2      | 2 (combined)          | 9095 / 9096        | http://localhost:8081 |
| `docker-compose-2broker-3controller.yml` | 2   | 3 (2 combined + 1 dedicated) | 9097 / 9098 | http://localhost:8082 |

Semuanya bisa jalan **berdampingan** (port, container name, network, dan volume
sudah dipisah).

```
.
├── docker-compose.yml                   # 3 broker KRaft + kafka-init + kafka-ui (+ optional app profile)
├── docker-compose-2broker.yml           # 2 broker KRaft + kafka-init + kafka-ui (+ optional app profile)
├── docker-compose-2broker-3controller.yml # 2 broker + 3 controller dalam 3 container (+ optional app profile)
├── scripts/
│   └── failover-test.sh                 # simulasi kegagalan controller/broker
├── cmd/
│   ├── producer/main.go       # producer: publish terus sampai di-stop
│   └── consumer/main.go       # consumer: consume terus sampai di-stop
├── internal/
│   ├── app/                   # logika producer/consumer (pakai watermill)
│   │   ├── consumer.go
│   │   ├── event.go
│   │   ├── kafka.go
│   │   └── producer.go
│   └── config/config.go       # konfigurasi dari environment variable
├── build/
│   ├── Dockerfile.producer
│   └── Dockerfile.consumer
├── Makefile
└── .env.example
```

## 1. Stack (KRaft, 3 broker)

| Service      | Image                       | Host port         | Fungsi                              |
|--------------|-----------------------------|-------------------|-------------------------------------|
| `kafka-1`    | `apache/kafka:3.9.1`        | `localhost:9092`  | broker + controller (node 1)        |
| `kafka-2`    | `apache/kafka:3.9.1`        | `localhost:9093`  | broker + controller (node 2)        |
| `kafka-3`    | `apache/kafka:3.9.1`        | `localhost:9094`  | broker + controller (node 3)        |
| `kafka-init` | `apache/kafka:3.9.1`        | -                 | buat topic, lalu exit               |
| `kafka-ui`   | `ghcr.io/kafbat/kafka-ui`   | `localhost:8080`  | web UI                              |

Tidak ada ZooKeeper. tiap node jalan di mode **combined** (`broker,controller`) dengan
quorum `1@kafka-1:29093,2@kafka-2:29093,3@kafka-3:29093`.

Tiga listener per broker:

- `INTERNAL` `:29092` — untuk container di dalam network compose
- `EXTERNAL` `:9092` — untuk aplikasi yang jalan di host (`localhost`)
- `CONTROLLER` `:29093` — trafik quorum KRaft

Topic yang dibuat `kafka-init`: `demo-topic` dan `demo-events`
(3 partisi, replication factor 3).

```bash
docker compose up -d      # atau: make up
docker compose ps
docker compose logs -f kafka-1
```

Cek UI: <http://localhost:8080>

## 2. Stack (KRaft, 2 broker)

File: `docker-compose-2broker.yml`

| Service      | Image                       | Host port         | Fungsi                       |
|--------------|-----------------------------|-------------------|------------------------------|
| `kafka2-1`   | `apache/kafka:3.9.1`        | `localhost:9095`  | broker + controller (node 1) |
| `kafka2-2`   | `apache/kafka:3.9.1`        | `localhost:9096`  | broker + controller (node 2) |
| `kafka2-init`| `apache/kafka:3.9.1`        | -                 | buat topic, lalu exit        |
| `kafka2-ui`  | `ghcr.io/kafbat/kafka-ui`   | `localhost:8081`  | web UI                       |

```bash
docker compose -f docker-compose-2broker.yml up -d     # atau: make up-2
docker compose -f docker-compose-2broker.yml ps -a
make topics-2
```

Cek UI: <http://localhost:8081>

Quorum controller: `1@kafka2-1:29093,2@kafka2-2:29093`.
Topic `demo-topic` / `demo-events`: **2 partisi, replication factor 2**.

### Perbedaan penting vs stack 3 broker

| Aspek | 3 broker | 2 broker |
|---|---|---|
| Replication factor | 3 | 2 (maksimal, tidak bisa 3) |
| `min.insync.replicas` | 2 | **1** (default), bisa di-set 2 lewat `.env` |
| Partisi topic | 3 | 2 |
| Toleransi 1 broker mati | ya (quorum controller 2/3 masih tercapai) | **tidak** — quorum controller butuh 2 dari 2 |
| `__consumer_offsets` RF | 3 | 2 |

> **Caveat (sudah diuji):** kalau salah satu broker di cluster 2-broker mati,
> quorum controller hilang (`RaftManager: Election has timed out`) karena butuh
> 2 dari 2 vote. Akibatnya:
> - write ke partisi yang leader-nya masih hidup **masih berhasil**
>   (`min.insync.replicas=1`), tapi
> - operasi metadata (create/describe topic) jadi timeout, dan
> - partisi yang leader-nya ada di broker yang mati tidak tersedia.
>
> Setelah broker yang down di-start lagi, cluster langsung pulih
> (quorum kembali, ISR penuh lagi).
>
> Kalau butuh toleransi 1 broker mati, pakai stack 3 broker.

## 3. Stack (2 broker + 3 controller, 3 container)

File: `docker-compose-2broker-3controller.yml`

Di KRaft, **quorum controller terpisah dari jumlah broker**, jadi topologi
"2 broker + 3 controller" itu valid. Di file ini 3 controller itu cukup
3 container: dua controller di-satukan dengan broker di container yang sama
(mode **combined**), satu lagi controller-only.

```
node-1 (node id 1) = broker + controller  (voter)
node-2 (node id 2) = broker + controller  (voter)
node-3 (node id 3) = controller only      (voter)

controller quorum : 1@node-1:29093, 2@node-2:29093, 3@node-3:29093
                    -> majority = 2, tahan 1 controller mati
brokers           : node-1, node-2 (replication factor max 2)
```

| Service   | Node id | Host port | Fungsi                            |
|-----------|---------|-----------|-----------------------------------|
| `node-1`  | 1       | 9097      | broker + controller (voter)       |
| `node-2`  | 2       | 9098      | broker + controller (voter)       |
| `node-3`  | 3       | -         | controller only (voter)           |
| `kb-init` | -       | -         | buat topic, lalu exit             |
| `kb-ui`   | -       | 8082      | web UI                            |

```bash
make up-3           # atau: docker compose -f docker-compose-2broker-3controller.yml up -d
make ps-3
make topics-3
```

Cek UI: <http://localhost:8082>

Konfigurasi penting (dari validasi Kafka 3.9):

- **combined** (`broker,controller`): `controller.listener.names=CONTROLLER`
  harus ada di `listeners`, `inter.broker.listener.name` harus listener lain,
  dan node id-nya harus ada di `controller.quorum.voters`.
- **controller-only**: `listeners` hanya boleh berisi controller listener, dan
  node id-nya harus ada di `controller.quorum.voters`.
- Kalau pakai mode **broker-only**, node id broker **tidak boleh** ada di
  `controller.quorum.voters`.

### Simulasi kegagalan

```bash
make failover          # skenario A: node-3 (controller only) mati
make failover-broker   # skenario B: node-2 mati = 1 broker + 1 controller
make failover-all      # keduanya
```

Script: `scripts/failover-test.sh` (bisa dijalankan ulang kapan saja).

Yang diukur tiap langkah: jumlah node hidup, controller leader + epoch,
anggota quorum, metadata operation (`kafka-topics.sh --describe`), dan
produce→consume roundtrip.

**Skenario A — controller-only (node-3) mati:**

```
  baseline:
    nodes running      : 3 / 3
    controller leader   : 3 (epoch 1)
    quorum members      : 3=Leader 1=Follower 2=Follower
    metadata operation  : OK
    produce + consume   : OK

  -> stopping node-3
    nodes running      : 2 / 3
    controller leader   : 1 (epoch 2)      <-- election baru (node-3 tadi leader)
    quorum members      : 1=Leader 2=Follower 3=Follower
    metadata operation  : OK
    produce + consume   : OK

  -> restarting node-3 (rejoins the quorum)
    nodes running      : 3 / 3
    controller leader   : 1 (epoch 2)
    metadata operation  : OK
    produce + consume   : OK
```

Yang terjadi: sisa voter = node-1 + node-2 (2 dari 3 → majority tetap
terpenuhi). Karena node-3 kebetulan sedang jadi **leader**, Raft melakukan
election baru (leader berubah, epoch +1) — itu normal. Yang penting:
election-nya **berhasil** dan control plane tetap melayani (metadata
operation + produce/consume tetap OK, tidak timeout).

Kalau yang mati bukan leader, leader/epoch tidak berubah sama sekali.

**Skenario B — node combined (node-2) mati: 1 broker + 1 controller bareng:**
sisa voter = node-1 + node-3 (2 dari 3, majority tetap terpenuhi), sisa
broker = node-1 dengan 1 replica hidup. Produce/consume tetap OK karena
`min.insync.replicas=1`.

> Batasnya: kalau **2 voter mati bareng** (node-3 + node-2), quorum hilang
> dan control plane mati. Itu inherent dari quorum 3 voter, bukan bug config.

**Bandingkan dengan stack 2 controller (`docker-compose-2broker.yml`):**
di sana quorum cuma 2 voter, jadi begitu 1 controller mati majority hilang,
control plane mati (`RaftManager: Election has timed out`) dan metadata
operation mulai timeout. Stack 3 controller ini tahan 1 kegagalan controller
**dan** 1 kegagalan broker sekaligus.

## 4. Producer (Go + Watermill)

Publish ke topic terus-menerus tiap `PUBLISH_INTERVAL` (default `1s`) sampai
proses di-stop (`Ctrl+C` / `SIGTERM`).

```bash
make producer              # atau: go run ./cmd/producer
make producer-2            # terhadap cluster 2 broker
```

Isi `internal/app/producer.go`:
- `kafka.NewPublisher` (watermill-kafka, di atas sarama sync producer)
- `publisher.Publish(topic, msg)` blocking sampai broker ack
- payload JSON `{seq, timestamp, producer, message}`
- graceful shutdown: `signal.NotifyContext` → cancel context → publisher ditutup

## 5. Consumer (Go + Watermill)

Consume dari topic dengan consumer group sampai di-stop.

```bash
make consumer              # atau: go run ./cmd/consumer
make consumer-2            # terhadap cluster 2 broker
```

Isi `internal/app/consumer.go`:
- `kafka.NewSubscriber` + `subscriber.Subscribe(ctx, topic)` (watermill-kafka v3 API)
- `msg.Ack()` setelah diproses → offset di-commit
- payload JSON rusak → di-log lalu di-ack (drop, bukan infinite redelivery)
- consumer group baru mulai dari offset paling awal (`OffsetOldest`)

Offset consumer group:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 --describe --group demo-consumer-group
```

## 6. Jalanin producer + consumer di dalam Docker

```bash
docker compose --profile app up -d producer consumer
docker compose logs -f consumer
docker compose --profile app stop producer consumer

# versi 2 broker
docker compose -f docker-compose-2broker.yml --profile app up -d producer consumer
```

## Konfigurasi

Semua lewat environment variable (lihat `.env.example`):

| Variable                | Default (di host)                              | Arti                        |
|-------------------------|------------------------------------------------|-----------------------------|
| `KAFKA_BROKERS`         | `localhost:9092,localhost:9093,localhost:9094` | bootstrap servers           |
| `KAFKA_TOPIC`           | `demo-topic`                                   | topic                       |
| `KAFKA_CONSUMER_GROUP`  | `demo-consumer-group`                          | consumer group              |
| `KAFKA_CLIENT_ID`       | `kafkademo`                                    | Kafka client id             |
| `PUBLISH_INTERVAL`      | `1s`                                           | jeda antar publish          |
| `LOG_LEVEL`             | `info`                                         | `info` / `debug`            |

Di dalam container compose, `KAFKA_BROKERS` di-override ke
`kafka-1:29092,kafka-2:29092,kafka-3:29092` (listener INTERNAL) — atau
`kafka2-1:29092,kafka2-2:29092` untuk stack 2 broker, atau
`kb-1:29092,kb-2:29092` untuk stack 2 broker + 3 controller.

Port broker dan port UI bisa di-override lewat `.env`:

```bash
cp .env.example .env
```

## Perintah Make

```
make up          # start semua (3 broker + init + UI)
make down        # stop, data volume disimpan
make clean       # stop + hapus volume
make ps          # status container
make logs        # tail semua log
make topics      # list topic
make init        # (re)buat topic
make producer    # jalanin producer di host
make consumer    # jalanin consumer di host
make build       # build binary ke ./bin

make up-2        # start stack 2 broker + init + UI (port 9095/9096, UI 8081)
make down-2      # stop stack 2 broker
make clean-2     # stop + hapus volume stack 2 broker
make ps-2        # status container stack 2 broker
make logs-2      # tail log stack 2 broker
make topics-2    # list topic stack 2 broker
make init-2      # (re)buat topic stack 2 broker
make producer-2  # producer di host -> cluster 2 broker
make consumer-2  # consumer di host -> cluster 2 broker

make up-3        # start stack 2 broker + 3 controller + UI (port 9097/9098, UI 8082)
make down-3      # stop stack 2b3c
make clean-3     # stop + hapus volume stack 2b3c
make ps-3        # status container stack 2b3c
make logs-3      # tail log stack 2b3c
make topics-3    # list topic stack 2b3c
make init-3      # (re)buat topic stack 2b3c
make producer-3  # producer di host -> cluster 2b3c
make consumer-3  # consumer di host -> cluster 2b3c
make failover    # simulasi 1 controller mati
make failover-broker # simulasi 1 controller + 1 broker mati
make failover-all # semua skenario failover
```

## Cek cepat

```bash
# lihat pesan langsung dari kafka
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic demo-topic --from-beginning
```
