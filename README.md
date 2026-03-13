# Tugas A02  - Arsitektur Aplikasi Web  

# Order Processing System with RabbitMQ and PostgreSQL

Implementasi ini memenuhi tugas workload design dengan arsitektur event-driven sederhana. Sistem mensimulasikan pemrosesan order barang menggunakan satu producer, satu RabbitMQ broker, satu consumer, dan PostgreSQL untuk menyimpan status hasil pemrosesan order.

Project ini sekarang bisa dijalankan full container dengan Docker Compose, jadi instalasi Python lokal bersifat opsional.

## AI Usage Statement
AI digunakan sebagai alat bantu untuk merapikan bahasa, memperjelas penulisan laporan, serta membantu autocomplete pemrograman. Seluruh isi, hasil percobaan, dan analisis berasal dari pekerjaan dan observasi saya sendiri.

# Order Processing System with RabbitMQ and PostgreSQL

Sistem ini mensimulasikan pemrosesan order barang menggunakan:

- satu **producer**
- satu **RabbitMQ broker**
- satu **consumer**
- **PostgreSQL** untuk menyimpan status hasil pemrosesan order

## Komponen Sistem

- **Producer:** `producer.py`  
- **Queue:** `order_created`  
- **Consumer:** `consumer.py`  
- **Broker:** container RabbitMQ dari `docker-compose.yml`  
- **Database:** container PostgreSQL dari `docker-compose.yml`

## Alur Sistem

Ketika sebuah order dibuat:

1. **Producer** menghasilkan event `order_created`.
2. Event dikirim ke **RabbitMQ** untuk dimasukkan ke dalam queue.
3. **Consumer** membaca queue RabbitMQ secara **asynchronous**.
4. Consumer memproses event tersebut.
5. Consumer melakukan **INSERT ke tabel `order_statuses` di PostgreSQL** sebagai status pemrosesan order.

---

# Dokumentasi Percobaan

## Menyalakan Docker Compose

![Menyalakan](img/img1.png)

## Memastikan Queue sudah terisi di tampilan RabbitMQ

![RabbitMQ UI Queue](img/img2.png)

---

## Memastikan Queue sudah terisi di CLI RabbitMQ

![RabbitMQ CLI Queue](img/img3.png)

---

## Menyalakan Consumer

![Consumer Running](img/img4.png)

---

## Melihat perubahan hasil consumed queue dari 1 ke 0

![Queue Consumed](img/img5.png)

---

## Consumer mengirim Insert ke PostgreSQL

![PostgreSQL Insert](img/img6.png)

---

# Menjawab Soal

Pada sistem yang saya desain, producer tidak langsung berkomunikasi secara sinkronus dengan consumer, dan sebaliknya. Producer hanya perlu mengirimkan event ke RabbitMQ. Consumer kemudian dapat membaca event dari queue RabbitMQ kapan saja dan memprosesnya ketika consumer tersedia. Oleh karena itu komunikasi ini bersifat asynchronous.

Perbedaannya dengan pola request-response yang biasa kita lihat adalah sebagai berikut:

Pada pola request-response, Client mengirim request seperti GET atau POST langsung ke server, Client mengharapkan response secara langsung, Jika koneksi lambat atau server tidak merespons, request bisa gagal atau timeout.

Sedangkan pada desain event-driven asynchronous, Producer mengirim event ke broker (RabbitMQ), bukan langsung ke consumer Producer tidak perlu menunggu hasil pemrosesan. Consumer dapat memproses event beberapa saat setelah event dikirim.Broker berperan sebagai penengah dan penampung antrian event (queue).

Dengan desain ini, sistem menjadi lebih tahan terhadap beban tinggi, lebih fleksibel, dan lebih scalable karena producer dan consumer tidak saling bergantung secara langsung.

### Cara menjalankan dengan Docker Compose

1. Build image aplikasi lalu jalankan broker dan database terlebih dulu.

```bash
docker compose up -d --build rabbitmq postgres
```

RabbitMQ tersedia di host port `5673`, dashboard management di `15673`, dan PostgreSQL di `5433` agar tidak bentrok dengan service lokal lain.

2. Kirim satu event order dari producer container.

```bash
docker compose run --rm producer --order-id 101 --product Laptop --quantity 1
```

3. Atau kirim beberapa event demo sekaligus.

```bash
docker compose run --rm demo-publisher
```

4. Sebelum consumer dijalankan, lihat isi queue di RabbitMQ.

RabbitMQ UI: buka `http://localhost:15673`, login `guest/guest`, lalu buka tab `Queues and Streams`. Queue `order_created` akan terlihat setelah producer atau publisher pertama kali dijalankan.

Verifikasi lewat CLI:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

Jika consumer belum aktif, hasil yang normal adalah queue `order_created` memiliki `messages > 0` dan `consumers = 0`.

5. Jalankan consumer setelah queue terlihat.

```bash
docker compose up -d consumer
```

6. Lihat log consumer secara real-time.

```bash
docker compose logs -f consumer
```

7. Verifikasi hasil di PostgreSQL.

```bash
docker compose exec postgres psql -U postgres -d order_processing -c "SELECT order_id, product, quantity, status, processed_at FROM order_statuses ORDER BY order_id;"
```

### Cara menjalankan dengan Python lokal

1. Jalankan RabbitMQ dan PostgreSQL.

```bash
docker compose up -d rabbitmq postgres
```

2. Install dependency Python.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

3. Jalankan consumer.

```bash
python consumer.py --port 5673 --db-port 5433
```

4. Kirim event.

```bash
python producer.py --order-id 101 --product Laptop --quantity 1 --port 5673
python publish_demo_orders.py --port 5673
```

## Testing

### Skenario pengujian

1. Jalankan `docker compose up -d --build rabbitmq postgres`.
2. Kirim beberapa event memakai `docker compose run --rm demo-publisher`.
3. Buka dashboard RabbitMQ di `http://localhost:15673` dan pastikan queue `order_created` memiliki message karena consumer belum aktif.
4. Jalankan `docker compose up -d consumer`.
5. Amati log consumer yang memproses setiap order secara berurutan lewat `docker compose logs -f consumer`.
6. Jalankan query PostgreSQL untuk memastikan status berubah menjadi `processed`.