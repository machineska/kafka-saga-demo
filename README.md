# Distributed Transaction Demo — Saga Choreography (Kafka + Kong)

Demo *Saga Choreography Pattern* event-driven: **Order Service** dan **Payment Service**
berkoordinasi lewat **Apache Kafka** untuk mensimulasikan **Global Commit** & **Global
Rollback (Compensating Transaction)** secara asinkron. Gateway: **Kong (DB-less)**.

## Arsitektur

```
Client ──HTTP──► Kong (:8000) ──► Order Service ──► order_db (PENDING)
                                       │ publish OrderCreated
                                       ▼
                                  Kafka (order-events)
                                       ▼
                               Payment Service ──► payment_db
                                       │ amount<=500000 → PaymentSuccess
                                       │ amount >500000 → PaymentFailed
                                       ▼
                                Kafka (payment-events)
                                       ▼
                          Order Service → SUCCESS / CANCELLED
```

## Akses (port yang diekspos)

| URL | Komponen |
|-----|----------|
| http://localhost:8000 | Kong Proxy (entry point API) |
| http://localhost:8001 | Kong Admin API |
| http://localhost:8002 | **Kong Manager UI** (read-only) |
| http://localhost:8080 | **Kafka-UI** |

## Menjalankan

```bash
docker compose up --build       # build + jalankan (foreground)
docker compose up --build -d    # atau detached (background)
```

Tunggu sampai semua container healthy. Healthcheck + retry sudah menangani urutan startup
secara otomatis (service aplikasi baru start setelah Kafka & Postgres benar-benar siap).

Cek status:

```bash
docker compose ps
```

---

## Mekanisme Pengujian (Acceptance Criteria)

Tiga skenario berikut adalah cara membuktikan Saga bekerja. Semua request masuk lewat
**Kong** di `http://localhost:8000`.

### Skenario 1 — Global Commit (sukses, `amount <= 500000`)

```bash
# 1) Buat order
curl -s -X POST http://localhost:8000/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"amount":150000,"customer_id":"cust-1"}'
```

Response awal (status **PENDING**):

```json
{"id":"13089317-...","customer_id":"cust-1","amount":"150000.00","status":"PENDING", ...}
```

```bash
# 2) Cek status pakai order_id dari response di atas
curl -s http://localhost:8000/api/v1/orders/<ORDER_ID>
```

Dalam <1 detik status berubah menjadi **SUCCESS**:

```json
{"id":"13089317-...","status":"SUCCESS", ...}
```

> Verifikasi: di `payment_db` muncul record `SUCCESS`. Di **Kafka-UI** topic
> `payment-events` muncul event `PaymentSuccess`.

### Skenario 2 — Global Rollback / Kompensasi (gagal, `amount > 500000`)

```bash
curl -s -X POST http://localhost:8000/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"amount":750000,"customer_id":"cust-2"}'
```

`amount` di atas ambang `500000` memicu simulasi kegagalan. Status order berakhir
**CANCELLED**:

```bash
curl -s http://localhost:8000/api/v1/orders/<ORDER_ID>
# -> "status":"CANCELLED"
```

> Verifikasi: di `payment_db` record berstatus `FAILED` + `reason`. Di **Kafka-UI**
> topic `payment-events` muncul event `PaymentFailed`.

### Skenario 3 — Idempotency (at-least-once safety)

```bash
# Hitung jumlah record pembayaran
docker exec payment-db psql -U payment -d payment_db -t -c "SELECT count(*) FROM payments;"

# Restart consumer — event berpotensi terkonsumsi ulang
docker compose restart payment-service

# Hitung lagi: jumlah HARUS sama (tidak ada double-charge)
docker exec payment-db psql -U payment -d payment_db -t -c "SELECT count(*) FROM payments;"
```

### Inspeksi database langsung (opsional)

```bash
docker exec order-db   psql -U order   -d order_db   -c "SELECT id,amount,status FROM orders;"
docker exec payment-db psql -U payment -d payment_db -c "SELECT order_id,amount,status,reason FROM payments;"
```

### Mengamati alur lewat log

```bash
docker compose logs -f order-service payment-service
```

Setiap langkah Saga mencetak log bertanda `[ORDER]` / `[PAYMENT]`, mis.:

```
[ORDER]   Created order <id> amount=150000 status=PENDING
[ORDER]   Published OrderCreated -> topic=order-events key=<id>
[PAYMENT] Received OrderCreated <id> amount=150000
[PAYMENT] Order <id> payment SUCCESS
[PAYMENT] Published PaymentSuccess -> topic=payment-events key=<id>
[ORDER]   Received PaymentSuccess for order <id>
[ORDER]   Order <id> status updated to SUCCESS
```

## Stop & bersih-bersih

```bash
docker compose down          # stop + hapus container
docker compose down -v        # stop + hapus volume (reset total)
```

---

## Memahami Saga & Implementasinya di Proyek Ini

### Masalah: transaksi lintas service

Di arsitektur monolit, satu transaksi database (`BEGIN ... COMMIT/ROLLBACK`) bisa
menjamin **atomicity** — semua berhasil atau semua batal. Di **microservices**, tiap
service punya database sendiri (*database-per-service*). Tidak ada satu transaksi DB yang
membentang dua database, dan distributed transaction klasik (2-Phase Commit) bersifat
*blocking*, rapuh, dan tidak cocok untuk sistem event-driven.

**Saga** menyelesaikan ini: alih-alih satu transaksi besar, kita memecahnya menjadi
**rangkaian transaksi lokal** di tiap service. Bila satu langkah gagal, Saga menjalankan
**compensating transaction** (transaksi pembalik) untuk mengembalikan sistem ke keadaan
konsisten. Inilah pengganti "rollback" di dunia terdistribusi.

### Choreography vs Orchestration

Ada dua gaya Saga:

| | Orchestration | **Choreography (dipakai di sini)** |
|---|---|---|
| Koordinasi | Ada 1 *orchestrator* pusat yang memerintah tiap service | Tidak ada pusat; tiap service **bereaksi terhadap event** |
| Kopling | Lebih terpusat | Lebih *loosely coupled* |
| Komunikasi | Command/response | **Publish/subscribe event** lewat broker (Kafka) |

Proyek ini memakai **Choreography**: tidak ada koordinator. Tiap service hanya tahu
"kalau ada event X, aku lakukan Y lalu terbitkan event Z". Saga "mengalir" sendiri lewat
rantai event di Kafka.

### Alur Saga di proyek ini

Satu transaksi global "buat order + bayar" dipecah menjadi langkah-langkah lokal:

```
T1  Order Service : simpan order status PENDING        (transaksi lokal di order_db)
       └─ terbitkan event OrderCreated  ─────────────► topic order-events

T2  Payment Service: proses pembayaran                 (transaksi lokal di payment_db)
       ├─ sukses → simpan SUCCESS, terbitkan PaymentSuccess ─► topic payment-events
       └─ gagal  → simpan FAILED,  terbitkan PaymentFailed  ─► topic payment-events

T3  Order Service : reaksi atas hasil pembayaran       (transaksi lokal di order_db)
       ├─ PaymentSuccess → status SUCCESS    (Global Commit)
       └─ PaymentFailed  → status CANCELLED  (Compensating Transaction / Rollback)
```

Langkah `T3` yang menerima `PaymentFailed` lalu menetapkan order menjadi `CANCELLED`
**adalah** compensating transaction-nya: ia membatalkan efek `T1` (order yang tadinya
PENDING) secara logis, sehingga sistem kembali konsisten — order tidak menggantung.

### Bagaimana setiap properti penting dijamin

- **Asinkron & non-blocking.** Endpoint `POST /orders` langsung membalas `PENDING` tanpa
  menunggu pembayaran. Koordinasi terjadi di belakang layar lewat event Kafka. Klien tidak
  pernah terblokir menunggu service lain.

- **Loosely coupled.** Order Service tidak pernah memanggil Payment Service secara
  langsung (tidak ada HTTP antar-service). Keduanya hanya berbagi kontrak **event** lewat
  topic. Mematikan salah satu service tidak membuat yang lain error — event menumpuk di
  Kafka dan diproses saat service hidup lagi.

- **At-least-once + Idempotency.** Kafka menjamin pengiriman *at-least-once* (event bisa
  terkirim ulang saat retry/restart). Agar tidak terjadi efek ganda (mis. double-charge),
  tiap consumer bersifat **idempoten**:
  - *Payment Service* menolak `order_id` yang sudah ada (cek di DB + `UNIQUE` constraint).
  - *Order Service* mengabaikan event bila order sudah berstatus final (`SUCCESS`/`CANCELLED`).

- **Ordering per-order.** Setiap event memakai **message key = `order_id`**, sehingga
  semua event untuk satu order jatuh ke partition yang sama dan terproses berurutan.

### Pemetaan konsep → kode

| Konsep Saga | Lokasi di proyek |
|-------------|------------------|
| Transaksi lokal T1 + terbit `OrderCreated` | `order-service/app/main.py` → `create_order()` |
| Transaksi lokal T2 + logika sukses/gagal | `payment-service/app/main.py` → `_process_order_created()` |
| Compensating transaction (T3) | `order-service/app/main.py` → `consume_payment_events()` |
| Idempotency guard | cek status final (order) & `UNIQUE order_id` (payment) di `models.py` |
| Kontrak event (envelope JSON) | `schemas.py` + serialisasi di `kafka_client.py` |
| Topic `order-events`, `payment-events` | dibuat otomatis oleh Kafka (`AUTO_CREATE_TOPICS`) |

### Catatan teknis singkat

- **Serialisasi event:** JSON polos (tanpa Schema Registry), message key = `order_id`.
- **DB init:** SQLAlchemy `create_all()` saat startup (tanpa migration tool).
- **Startup orchestration:** healthcheck + `depends_on: service_healthy` + retry/backoff
  di level aplikasi (lihat `database.py` & `kafka_client.py`).
- **Kong Manager** read-only karena Kong berjalan DB-less (sumber kebenaran: `kong.yml`).
