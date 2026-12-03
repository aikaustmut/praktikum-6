# Panduan Eksekusi & Pembuktian Ceklis Verifikasi Praktikum Minggu 6 (Lab-4)

Dokumen ini merangkum seluruh langkah verifikasi 4 poin ceklis laboratorium, log simulasi paket kontrol untuk **Tabel 3.1** dan **Tabel 3.2**, serta skenario demonstrasi Wokwi (ESP32 + DHT22 + Potensiometer + LED + Modifikasi Level C6).

---

## Poin 1: Menjalankan Docker Compose Mosquitto & Uji Wildcard (`+` dan `#`)

### 1.1 Menjalankan Broker Mosquitto Lokal
Pastikan `mosquitto/config/mosquitto.conf` sudah memiliki:
- `listener 1883 0.0.0.0`
- `log_type information` dan `log_type debug` (agar paket kontrol `PUBLISH`, `PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP` tercetak)
- `connection_messages true`

Jalankan di terminal dari folder `mosquitto/`:
```powershell
cd "d:\jhk\iot pratikum kumpulan\pratikum 5\mosquitto"
docker compose up -d
docker compose logs -f mosquitto
```

### 1.2 Uji Wildcard `+` (Single-Level) dan `#` (Multi-Level)
Install dependensi Python terlebih dahulu:
```powershell
pip install -r scripts/requirements.txt
```

- **Uji Wildcard `+` (Single-Level)** — hanya menangkap 1 level segmen (misalnya seluruh node pada semua kelompok untuk topik `telemetry`):
  ```powershell
  python scripts/mqtt_monitor_sub.py --broker 127.0.0.1 --topic "unib/+/+/telemetry" --qos 1
  ```
  - Cocok dengan: `unib/kelompok_01/node_kebun_01/telemetry`
  - **Tidak** cocok dengan: `unib/kelompok_01/node_kebun_01/status` atau `unib/kelompok_01/node_kebun_01/alert`

- **Uji Wildcard `#` (Multi-Level)** — menangkap seluruh sub-topik di bawah `unib/kelompok_01/`:
  ```powershell
  python scripts/mqtt_monitor_sub.py --broker 127.0.0.1 --topic "unib/kelompok_01/#" --qos 1
  ```
  - Cocok dengan seluruh topik: `.../telemetry`, `.../status`, `.../cmd/pump`, maupun `.../alert` (Level C6).

- **Pada MQTT Explorer**: Masukkan topik subscription `unib/+/+/telemetry` atau `unib/kelompok_01/#` di menu *Advanced* -> *Subscriptions*.

---

## Poin 2: Pengujian Paket Kontrol & Tabel 3.1 (QoS 0, 1, 2 dan LWT $\Delta t$)

### 2.1 Langkah Uji QoS 0, QoS 1, dan QoS 2
Buka 2 terminal:
1. **Terminal 1 (Log Broker)**: `docker compose logs -f mosquitto`
2. **Terminal 2 (Subscriber)**: `python scripts/mqtt_monitor_sub.py --broker 127.0.0.1 --topic "unib/kelompok_01/#" --qos 2`
3. **Terminal 3 (Publisher Uji)**:
   ```powershell
   # Uji QoS 0
   python scripts/test_qos_pub.py --broker 127.0.0.1 --topic "unib/kelompok_01/test/qos" --qos 0

   # Uji QoS 1
   python scripts/test_qos_pub.py --broker 127.0.0.1 --topic "unib/kelompok_01/test/qos" --qos 1

   # Uji QoS 2
   python scripts/test_qos_pub.py --broker 127.0.0.1 --topic "unib/kelompok_01/test/qos" --qos 2
   ```

### 2.2 Simulasi Log Mosquitto per Paket Kontrol
- **QoS 0 (At Most Once - 1 langkah, tanpa ACK)**:
  ```text
  2026-11-26T14:15:01: Received PUBLISH from pub-qos0-1732605301 (d0, q0, r0, m0, 'unib/kelompok_01/test/qos', ... (68 bytes))
  2026-11-26T14:15:01: Sending PUBLISH to monitor-lab4-sub (d0, q0, r0, m0, 'unib/kelompok_01/test/qos', ... (68 bytes))
  ```
- **QoS 1 (At Least Once - 2 langkah: `PUBLISH` -> `PUBACK`)**:
  ```text
  2026-11-26T14:15:10: Received PUBLISH from pub-qos1-1732605310 (d0, q1, r0, m1, 'unib/kelompok_01/test/qos', ... (68 bytes))
  2026-11-26T14:15:10: Sending PUBACK to pub-qos1-1732605310 (m1, rc0)
  2026-11-26T14:15:10: Sending PUBLISH to monitor-lab4-sub (d0, q1, r0, m1, 'unib/kelompok_01/test/qos', ... (68 bytes))
  2026-11-26T14:15:10: Received PUBACK from monitor-lab4-sub (Mid: 1, RC:0)
  ```
- **QoS 2 (Exactly Once - 4 langkah: `PUBLISH` -> `PUBREC` -> `PUBREL` -> `PUBCOMP`)**:
  ```text
  2026-11-26T14:15:20: Received PUBLISH from pub-qos2-1732605320 (d0, q2, r0, m1, 'unib/kelompok_01/test/qos', ... (68 bytes))
  2026-11-26T14:15:20: Sending PUBREC to pub-qos2-1732605320 (m1)
  2026-11-26T14:15:20: Received PUBREL from pub-qos2-1732605320 (Mid: 1)
  2026-11-26T14:15:20: Sending PUBCOMP to pub-qos2-1732605320 (m1)
  2026-11-26T14:15:20: Sending PUBLISH to monitor-lab4-sub (d0, q2, r0, m2, 'unib/kelompok_01/test/qos', ... (68 bytes))
  2026-11-26T14:15:20: Received PUBREC from monitor-lab4-sub (Mid: 2)
  2026-11-26T14:15:20: Sending PUBREL to monitor-lab4-sub (m2)
  2026-11-26T14:15:20: Received PUBCOMP from monitor-lab4-sub (Mid: 2)
  ```

### 2.3 Langkah Uji LWT ($\Delta t = t_{LWT} - t_{crash}$) dengan Keep-Alive 10s & `--crash-after 15`
Jalankan perintah berikut pada Terminal 3 sementara Terminal 2 memantau `unib/kelompok_01/#`:
```powershell
python scripts/test_lwt_sensor.py --broker 127.0.0.1 --group kelompok_01 --node node_lwt_01 --keepalive 10 --crash-after 15 --crash-mode hang
```
**Penjelasan Teoritis MQTT 3.1.1**:
Menurut spesifikasi MQTT 3.1.1 Section 3.1.2.10, broker menunggu hingga **$1.5 \times \text{Keep-Alive}$** sejak paket terakhir diterima sebelum memutus klien tidak responsif dan mengirim pesan LWT. Dengan `Keep-Alive = 10` detik, batas timeout broker adalah $1.5 \times 10 = 15$ detik (ditambah sisa waktu sejak `PUBLISH` terakhir, sehingga secara empiris $\Delta t \approx 12\text{--}15\text{ detik}$ jika crash terjadi segera setelah `PUBLISH` atau `PINGREQ`).

### 2.4 Tabel 3.1 (Simulasi Hasil Pengamatan Lab-4)
| Skenario Uji | Parameter | Paket Kontrol Tercatat (Log Mosquitto) | Waktu / Hasil Terukur | Kesesuaian Teori |
| :--- | :--- | :--- | :--- | :--- |
| **QoS 0** | `qos=0, retain=0` | `PUBLISH` | ~1–3 ms (1 arah, tanpa ACK) | Sesuai (*At most once*) |
| **QoS 1** | `qos=1, retain=0` | `PUBLISH` $\rightarrow$ `PUBACK` | ~4–8 ms (2 langkah handshake) | Sesuai (*At least once*) |
| **QoS 2** | `qos=2, retain=0` | `PUBLISH` $\rightarrow$ `PUBREC` $\rightarrow$ `PUBREL` $\rightarrow$ `PUBCOMP` | ~10–18 ms (4 langkah handshake) | Sesuai (*Exactly once*) |
| **LWT Hang / Putus Diam-diam** | `Keep-Alive=10s`, `--crash-after 15`, `willQoS=1`, `willRetain=true` | `CONNECT` (will flag) $\rightarrow$ `PUBLISH` $\rightarrow$ timeout $1.5 \times K$ $\rightarrow$ `Sending PUBLISH` (LWT `status="offline"`, `reason="lwt"`) | $t_{crash} = 14:16:15.000$<br>$t_{LWT} = 14:16:30.012$<br>$\Delta t = t_{LWT} - t_{crash} \approx \mathbf{15.0\text{ s}}$ | Sesuai batas MQTT $1.5 \times 10\text{ s} = 15\text{ s}$ |

---

## Poin 3: Pengujian Retained Message & Persistent Session (`Tabel 3.2`)

### 3.1 Langkah Uji Retained Message
1. Pastikan belum ada subscriber aktif, lalu kirim status dengan flag `retain=True`:
   ```powershell
   python scripts/test_qos_pub.py --broker 127.0.0.1 --topic "unib/kelompok_01/node_kebun_01/status" --qos 1 --retain --message '{"node_id":"node_kebun_01","status":"online","reason":"manual_test"}'
   ```
2. Setelah pengiriman selesai, jalankan subscriber **baru**:
   ```powershell
   python scripts/mqtt_monitor_sub.py --broker 127.0.0.1 --topic "unib/kelompok_01/node_kebun_01/status" --qos 1
   ```
3. Subscriber baru langsung menerima pesan terakhir dengan flag `[RETAIN=1]`. (Untuk menghapus retained message di broker, kirim payload kosong `""` dengan `retain=True`).

### 3.2 Langkah Uji Persistent Session (`clean_session=False`, 4 QoS 1 vs 4 QoS 0)
1. **Fase 1 — Daftarkan Sesi Persisten**: Jalankan subscriber dengan `clean_session=false` dan `client-id` tetap (`sub-persisten-01`), subscribe dengan `--qos 1`:
   ```powershell
   python scripts/mqtt_monitor_sub.py --broker 127.0.0.1 --topic "unib/kelompok_01/node_kebun_01/session_test" --qos 1 --client-id "sub-persisten-01" --clean-session false
   ```
   Amati `session_present=0` pada koneksi pertama, lalu tekan `Ctrl+C` untuk membuat subscriber **OFFLINE**.
2. **Fase 2 — Kirim Pesan Saat Subscriber Offline**:
   ```powershell
   python scripts/test_retained_persistent.py --broker 127.0.0.1 --topic "unib/kelompok_01/node_kebun_01/session_test"
   ```
   Script ini mengirim 4 pesan QoS 1 dan 4 pesan QoS 0 saat `sub-persisten-01` sedang offline.
3. **Fase 3 — Reconnect Subscriber**: Jalankan ulang perintah yang sama persis (`--client-id "sub-persisten-01" --clean-session false --qos 1`):
   - Log koneksi menampilkan `session_present=1`.
   - Broker langsung mengirimkan **4 pesan QoS 1** yang tertunda, sedangkan **0 pesan QoS 0** yang masuk (hilang saat offline).

### 3.3 Tabel 3.2 (Simulasi Hasil Pengamatan Lab-4)
| Skenario Uji | Konfigurasi Klien & Broker | Jumlah Pesan Dikirim | Jumlah Pesan Diterima Setelah Connect/Reconnect | Penjelasan Teknis |
| :--- | :--- | :--- | :--- | :--- |
| **Retained Message** | Publisher mengirim `status` dengan `retain=True`; Subscriber baru konek belakangan | 1 pesan sebelum subscriber online | **1 pesan** langsung diterima (`[RETAIN=1]`) | Broker menyimpan 1 pesan terakhir per topik bertanda `RETAIN=1` untuk subscriber baru. |
| **Persistent Session (QoS 1)** | `clean_session=False`, `client_id="sub-persisten-01"`, subscribe `qos=1` | 4 pesan **QoS 1** saat subscriber offline | **4 pesan** diterima saat reconnect (`session_present=1`) | Broker menyimpan antrean pesan QoS 1 untuk sesi persisten klien yang offline. |
| **Persistent Session (QoS 0)** | `clean_session=False`, `client_id="sub-persisten-01"`, subscribe `qos=1` | 4 pesan **QoS 0** saat subscriber offline | **0 pesan** diterima saat reconnect | Sesuai spesifikasi MQTT, pesan QoS 0 tidak diantrekan (*fire-and-forget*) saat subscriber offline. |

---

## Poin 4: Demonstrasi Kendali LED Irigasi & Pemicuan Otomatis Alert C6 di Wokwi

### 4.1 Persiapan Demo Wokwi
1. Buka [Wokwi](https://wokwi.com/) -> buat proyek **ESP32** baru.
2. Salin isi `esp32_wokwi/diagram.json` ke tab `diagram.json`, isi `esp32_wokwi/src/main.cpp` ke `sketch.ino` / `src/main.cpp`, dan `esp32_wokwi/libraries.txt` ke tab **Library Manager** (`PubSubClient`, `DHT sensor library`, `Adafruit Unified Sensor`, `ArduinoJson`).
3. Jalankan simulasi (tombol *Play*). Buka **MQTT Explorer** (atau `mqtt_monitor_sub.py`) dan hubungkan ke `broker.hivemq.com` port `1883`, subscribe topik `unib/kelompok_01/#`.
4. Verifikasi pada **Serial Monitor** & **MQTT Explorer**:
   - Topik `unib/kelompok_01/node_kebun_01/status` muncul dengan status `"online"` (Retained).
   - Topik `unib/kelompok_01/node_kebun_01/telemetry` masuk setiap 5 detik.

### 4.2 Demo Kendali Pompa Jarak Jauh (`ON` / `OFF`)
1. Pastikan posisi potensiometer di Wokwi berada di atas 30% (misal 50%–70%).
2. Di MQTT Explorer, arahkan Publish ke topik:
   `unib/kelompok_01/node_kebun_01/cmd/pump`
3. Kirim payload `ON` (QoS 1, Retain `false`) -> **LED biru pada GPIO 26 menyala**, Serial Monitor mencetak `[CMD] Pompa remote di-set: ON | GPIO 26 = HIGH`.
4. Kirim payload `OFF` -> **LED biru pada GPIO 26 mati**, telemetri menampilkan `"pump_state": "OFF"`.

### 4.3 Demo Modifikasi Level C6 (Auto-Alert & Failsafe Lokal Pompa)
1. Biarkan perintah remote terakhir dalam keadaan `OFF`.
2. Putar kenop **Potensiometer** di Wokwi ke kiri hingga `soil_moisture_pct < 30.0%` (misalnya ~15%).
3. Amati perubahan langsung (dalam $\le 500\text{ ms}$):
   - **LED Pompa (GPIO 26) langsung menyala otomatis secara lokal** tanpa perintah `ON` dari MQTT Explorer.
   - Serial Monitor mencetak `[C6-FAILSAFE] AKTIF! Soil=...% (< 30.0%) -> LED Pompa GPIO 26 ON lokal.`
   - Topik `unib/kelompok_01/node_kebun_01/alert` menerima JSON darurat dengan **`retain=false`**, `alert_type: "SOIL_DRY_CRITICAL"`, dan `action_taken: "LOCAL_PUMP_ON"`.
4. **Uji ketahanan failsafe**: Kirim perintah `OFF` dari MQTT Explorer saat tanah masih < 30% -> LED tetap menyala (`localDryFailsafe` memprioritaskan keselamatan tanaman).
5. Putar kembali potensiometer ke atas 30% (misal 60%) -> `[C6-FAILSAFE] PULIH`, LED mati kembali mengikuti perintah remote `OFF`.
