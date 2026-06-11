---

# Product Requirement Document (PRD)

## Project Name: Distributed Transaction Demo (Saga Choreography) via Kafka & Kong

### 1. Overview & Goal

Proyek ini adalah sebuah prototipe/demo arsitektur microservices untuk mensimulasikan **Distributed Transaction** menggunakan **Saga Choreography Pattern** berbasis event-driven dengan **Apache Kafka** dan **Kong API Gateway**.

Tujuan utamanya adalah mendemonstrasikan mekanisasi **Global Commit** (jika seluruh node sukses) dan **Global Rollback / Compensating Transaction** (jika salah satu node gagal) secara asinkron tanpa memblokir utas (*non-blocking*).

---

### 2. Tech Stack & Environment

Semua komponen harus dijalankan di dalam lingkungan **Docker Compose** terisolasi dalam satu network bernama `saga-network`.

* **API Gateway:** Kong (DB-less mode, versi `3.x`)
* **Gateway UI:** Kong Manager (OSS, **built-in** di image Kong 3.x — tanpa container tambahan) untuk visualisasi Services, Routes, & Plugins
* **Event Broker:** Apache Kafka (KRaft Mode, versi `7.x` / tanpa Zookeeper)
* **Broker UI:** Kafka-UI (`provectuslabs/kafka-ui`) untuk visibilitas broker (topic, partition, message)
* **Microservices:** Python (FastAPI) dengan pustaka `aiokafka` (asinkron) dan `SQLAlchemy`
* **Databases:** 2x PostgreSQL Instance (Terpisah untuk menjaga prinsip *Database-per-Service*)

**Port & Access Reference (yang diekspos ke host):**

| URL / Port | Komponen | Fungsi |
|------------|----------|--------|
| `http://localhost:8000` | Kong Proxy | Entry point API client (`POST /api/v1/orders`) |
| `http://localhost:8001` | Kong Admin API | Backend untuk Kong Manager |
| `http://localhost:8002` | **Kong Manager UI** | Visualisasi Services / Routes / Plugins (read-only) |
| `http://localhost:8080` | **Kafka-UI** | Visualisasi topic & event mengalir |

> Catatan: PostgreSQL & Kafka broker bersifat *internal-only* di dalam `saga-network` (tidak wajib diekspos ke host untuk demo, opsional jika ingin akses `psql` langsung).

---

### 3. System Architecture & Flow

```
[ Client ] 
   │ (HTTP POST /api/v1/orders)
   ▼
[ Kong API Gateway ] (Port 8000)
   │ (Forward)
   ▼
[ Order Service ] ───(Write)───► [ Order DB ] (Status: PENDING)
   │
   │ (Publish: order-created)
   ▼
[ Kafka Broker ]
   │
   │ (Subscribe)
   ▼
[ Payment Service ] ───(Write)───► [ Payment DB ]
   │
   ├─► (Success) ──► Publish: payment-success ──► [ Order Service ] (Update status -> SUCCESS)
   └─► (Fail)    ──► Publish: payment-failed  ──► [ Order Service ] (Rollback status -> CANCELLED)

```

---

### 4. Detailed Component Specifications

#### A. Kong API Gateway (DB-less)

* **Proxy port:** Membuka port luar `8000` (lalu lintas API client).
* Membaca konfigurasi dari `kong.yml` (deklaratif).
* Melakukan routing otomatis dari path `/api/v1/orders` ke internal container `order-service:8000`.
* **Admin API:** Aktifkan di `0.0.0.0:8001` (`KONG_ADMIN_LISTEN`) — diperlukan sebagai backend Kong Manager.
* **Kong Manager (UI):** Aktifkan di `0.0.0.0:8002` (`KONG_ADMIN_GUI_LISTEN`), expose ke `http://localhost:8002`.
* Karena Kong berjalan **DB-less**, Kong Manager bersifat **read-only**: routing/service/plugin dapat divisualisasikan tapi tidak dapat diedit lewat UI (sumber kebenaran tetap `kong.yml`). Ini sesuai & cukup untuk tujuan demo (observasi konfigurasi gateway).

#### B. Kafka Topology

Dibutuhkan 2 topic utama dengan representasi skenario:

1. **Topic:** `order-events`
* Event: `OrderCreated` (Payload: `order_id`, `amount`, `customer_id`)


2. **Topic:** `payment-events`
* Event: `PaymentSuccess` (Payload: `order_id`, `payment_id`)
* Event: `PaymentFailed` (Payload: `order_id`, `reason`)

**Format Payload (Serialization):**

* Semua event di-serialize sebagai **JSON polos** (UTF-8), **bukan** Avro/Protobuf. Tidak ada Schema Registry untuk menjaga kesederhanaan demo.
* Setiap message memiliki struktur amplop (envelope) yang konsisten:

```json
{
  "event_type": "OrderCreated",
  "order_id": "<uuid>",
  "...": "field spesifik per event"
}
```

* **Message key** Kafka menggunakan `order_id` agar semua event untuk satu order jatuh ke partition yang sama (menjaga ordering per-order).



#### C. Node 1: Order Service & DB

* **Database (`order_db`):** Tabel `orders`:
* `id` UUID (PK)
* `customer_id` VARCHAR
* `amount` NUMERIC
* `status` VARCHAR: `PENDING` / `SUCCESS` / `CANCELLED`
* `created_at` TIMESTAMP (default now)
* `updated_at` TIMESTAMP (auto-update saat status berubah)
* **DB Initialization:** Skema tabel dibuat otomatis saat startup via SQLAlchemy `Base.metadata.create_all()` (tanpa Alembic/migration tool, sesuai prinsip demo yang ringkas). Operasi bersifat idempoten (`CREATE TABLE IF NOT EXISTS`).
* **Endpoint:**
* `POST /api/v1/orders` -> Menerima `amount` (dan opsional `customer_id`), simpan ke DB dengan status `PENDING`, lalu publish event `OrderCreated` ke Kafka. Mengembalikan `order_id` & status awal.
* `GET /api/v1/orders/{order_id}` -> Mengembalikan detail & status order saat ini (memudahkan observasi transisi status `PENDING → SUCCESS/CANCELLED` lewat HTTP tanpa perlu masuk ke `psql`).
* **Kafka Consumer:** Mendengarkan `payment-events` dengan `group_id = "order-service"`.
* Jika menerima `PaymentSuccess` -> Ubah status order terkait menjadi `SUCCESS` (**Commit**).
* Jika menerima `PaymentFailed` -> Ubah status order terkait menjadi `CANCELLED` (**Rollback/Kompensasi**).
* **Idempotency:** Sebelum meng-update, cek apakah order sudah dalam status final (`SUCCESS`/`CANCELLED`). Jika ya, event di-skip (anti double-processing pada at-least-once delivery).



#### D. Node 2: Payment Service & DB

* **Database (`payment_db`):** Tabel `payments`:
* `id` UUID (PK)
* `order_id` UUID (unique — satu pembayaran per order)
* `amount` NUMERIC
* `status` VARCHAR: `SUCCESS` / `FAILED`
* `reason` VARCHAR (nullable — alasan kegagalan)
* `created_at` TIMESTAMP (default now)
* **DB Initialization:** Sama seperti Order Service — skema dibuat otomatis via SQLAlchemy `create_all()` saat startup.
* **Kafka Consumer:** Mendengarkan `order-events` (Event `OrderCreated`) dengan `group_id = "payment-service"`.
* **Idempotency:** Sebelum memproses, cek apakah `order_id` sudah ada di tabel `payments`. Jika sudah, event di-skip (anti double-charge pada at-least-once delivery). Constraint `unique` pada `order_id` menjadi pengaman level DB.
* **Logic Simulasi Transaksi:**
* Jika `amount > 500000`, simulasikan **Gagal** (misal: Saldo tidak cukup). Tulis record status `FAILED` + `reason` ke DB, lalu publish `PaymentFailed`.
* Jika `amount <= 500000`, simulasikan **Sukses**. Tulis record status `SUCCESS` ke DB, lalu publish `PaymentSuccess`.



---

### 5. Reliability & Startup Orchestration

Karena ini sistem multi-container yang saling bergantung, **urutan startup** adalah sumber kegagalan paling umum pada demo (`docker compose up` pertama sering crash-loop). PRD ini mendefinisikan 3 lapis pertahanan:

#### A. Topic Auto-Creation

* Kafka dikonfigurasi dengan `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true` sehingga topic `order-events` & `payment-events` otomatis terbentuk saat producer/consumer pertama kali connect.
* Tidak diperlukan job/script terpisah untuk pre-create topic — menjaga compose tetap ringkas.

#### B. Healthcheck & Dependency Ordering (Docker Compose)

* **Kafka** dan **kedua PostgreSQL** wajib memiliki `healthcheck`.
* Contoh sinyal sehat:
* Postgres: `pg_isready -U <user>`
* Kafka: cek broker API siap (mis. `kafka-broker-api-versions` / cek port `9092` listen).
* Service Python (`order-service`, `payment-service`) menggunakan:

```yaml
depends_on:
  kafka:
    condition: service_healthy
  <db>:
    condition: service_healthy
```

Ini memastikan service Python baru start setelah dependensinya benar-benar siap menerima koneksi, bukan sekadar "container sudah running".

#### C. Application-Level Retry (Defense in Depth)

* Meskipun healthcheck sudah ada, koneksi awal `aiokafka` producer/consumer dan engine DB tetap dibungkus **retry dengan backoff** (mis. 5–10 kali percobaan, jeda beberapa detik).
* Alasan: healthcheck Kafka "ready" tidak selalu berarti broker siap melayani metadata request; retry singkat di startup menghilangkan flakiness ini.
* Jika setelah batas retry tetap gagal, service exit dengan log error yang jelas (biar Docker me-restart container, bukan hang diam-diam).

#### D. Demo-Friendly Logging

* Setiap langkah Saga **wajib** menghasilkan log terstruktur & mudah dibaca, agar alur terlihat hidup saat `docker compose logs -f`. Minimal:
* Order Service: `[ORDER] Created order <id> amount=<n> status=PENDING → published OrderCreated`
* Payment Service: `[PAYMENT] Received OrderCreated <id> → SUCCESS/FAILED → published Payment*`
* Order Service: `[ORDER] Received Payment* <id> → status updated to SUCCESS/CANCELLED`

---

### 6. Expected Target Directory Structure

Claude Code diharapkan menghasilkan struktur direktori berikut. Setiap service dipecah menjadi modul dengan tanggung jawab tunggal (*separation of concerns*) agar mudah dibaca & dipresentasikan:

```text
.
├── docker-compose.yml
├── kong.yml
├── order-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── __init__.py
│       ├── config.py          # Baca env var (DB URL, Kafka bootstrap, dll)
│       ├── database.py        # Engine, Session, init_db() + retry/backoff
│       ├── models.py          # SQLAlchemy ORM: tabel `orders`
│       ├── schemas.py         # Pydantic: request/response & payload event
│       ├── kafka_client.py    # Producer + Consumer (aiokafka) + retry/backoff + (de)serialize JSON
│       └── main.py            # FastAPI app: endpoints + wiring startup/shutdown + consumer loop
└── payment-service/
    ├── Dockerfile
    ├── requirements.txt
    └── app/
        ├── __init__.py
        ├── config.py          # Baca env var
        ├── database.py        # Engine, Session, init_db() + retry/backoff
        ├── models.py          # SQLAlchemy ORM: tabel `payments`
        ├── schemas.py         # Pydantic: payload event
        ├── kafka_client.py    # Producer + Consumer (aiokafka) + retry/backoff + (de)serialize JSON
        └── main.py            # FastAPI app: wiring startup/shutdown + consumer loop + logika simulasi

```

**Tanggung jawab tiap modul:**

| File | Tanggung Jawab |
|------|----------------|
| `config.py` | Memuat konfigurasi dari environment variable (database URL, Kafka bootstrap servers, nama topic, threshold). Satu sumber kebenaran konfigurasi. |
| `database.py` | Setup SQLAlchemy engine & session factory; `init_db()` untuk `create_all()` dengan retry/backoff menunggu Postgres siap. |
| `models.py` | Definisi tabel ORM (Order / Payment). |
| `schemas.py` | Skema Pydantic untuk validasi request/response HTTP dan struktur envelope event Kafka. |
| `kafka_client.py` | Inisialisasi `aiokafka` producer & consumer dengan retry/backoff; helper serialize/deserialize JSON; set message key = `order_id`. |
| `main.py` | Titik masuk aplikasi: registrasi endpoint (khusus order-service), orkestrasi startup/shutdown (init DB, start producer/consumer), dan loop konsumsi event + logika bisnis. |

---

### 7. Acceptance Criteria (How to Test)

> **Skenario 1: Global Commit (Sukses)**
> 1. Kirim HTTP POST ke `http://localhost:8000/api/v1/orders` dengan JSON `{"amount": 150000}`. Catat `order_id` dari response.
> 2. Polling `GET http://localhost:8000/api/v1/orders/{order_id}` (atau cek `order_db`): status harus berubah dengan cepat dari `PENDING` menjadi `SUCCESS`.
> 3. Cek database `payment_db`, record pembayaran dengan status `SUCCESS` berhasil terbuat.
> 
> 

> **Skenario 2: Global Rollback (Gagal/Kompensasi)**
> 1. Kirim HTTP POST ke `http://localhost:8000/api/v1/orders` dengan JSON `{"amount": 750000}` (memicu limit simulasi). Catat `order_id`.
> 2. Polling `GET http://localhost:8000/api/v1/orders/{order_id}` (atau cek `order_db`): status akhir order wajib berupa `CANCELLED`.
> 3. Cek Kafka-UI (`http://localhost:8080`), topic `payment-events` harus berisi message `PaymentFailed` untuk `order_id` tersebut.

> **Skenario 3: Idempotency (At-Least-Once Safety)**
> 1. Kirim order sukses, tunggu status `SUCCESS`.
> 2. Restart `payment-service` (`docker compose restart payment-service`) sehingga event `OrderCreated` berpotensi terkonsumsi ulang.
> 3. Verifikasi: tabel `payments` tetap hanya berisi **1 record** untuk `order_id` tersebut (tidak ada double-charge), dan status order tetap `SUCCESS`.
> 
> 

---

*End of PRD.*