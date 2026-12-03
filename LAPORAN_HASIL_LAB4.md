# Laporan Hasil Pengujian Praktikum Minggu 6 (Lab-4)

**Waktu Eksekusi Pengujian:** `2026-11-26 14:20:05.940`  
**Broker Uji:** `broker.hivemq.com:1883`  
**Namespace Isolasi Uji:** `unib/kelompok_01_9421ww/...`  
**Status Keseluruhan:** **SELURUH 4 UJI PROTOKOL & KOMPILASI FIRMWARE ESP32 LULUS (`PASSED`)**

---

## 1. Hasil Kompilasi Firmware ESP32 (`esp32_wokwi`)

Kompilasi `esp32_wokwi/src/main.cpp` menggunakan PlatformIO (`espressif32 @ 8.0.0`, Arduino framework `3.3.12`) berhasil tanpa galat (`[SUCCESS] Took 72.63 seconds`):

- **Board:** `esp32dev` (ESP32 240 MHz, 320 KB RAM, 4 MB Flash)
- **Library Terpasang:**
  - `PubSubClient @ 2.8.0`
  - `DHT sensor library @ 1.4.7`
  - `Adafruit Unified Sensor @ 1.1.15`
  - `ArduinoJson @ 7.4.3`
- **Penggunaan Memori:**
  - **RAM:** `14.4%` (`47,328 bytes` dari `327,680 bytes`)
  - **Flash:** `78.2%` (`1,025,028 bytes` dari `1,310,720 bytes`)
- **Artefak Binary:** `esp32_wokwi/.pio/build/esp32dev/firmware.bin` & `firmware.elf`

---

## 2. Hasil Uji 1 — Wildcard `+` vs `#`

Log mentah lengkap tersimpan di [01_wildcard_log.txt](file:///d:/jhk/iot%20pratikum%20kumpulan/pratikum%205/hasil_uji/01_wildcard_log.txt).

- **Pesan yang dipublikasikan (4 topik):**
  1. `unib/kelompok_01_9421ww/node_kebun_01/telemetry`
  2. `unib/kelompok_01_9421ww/node_kebun_02/telemetry`
  3. `unib/kelompok_01_9421ww/node_kebun_01/status`
  4. `unib/kelompok_01_9421ww/node_kebun_01/alert`
- **Hasil Subscriber `+` (`unib/kelompok_01_9421ww/+/telemetry`):** Menerima **2/2** pesan (`/telemetry` dari `node_kebun_01` dan `node_kebun_02`; pesan `/status` dan `/alert` tersaring).
- **Hasil Subscriber `#` (`unib/kelompok_01_9421ww/#`):** Menerima **4/4** seluruh pesan di bawah namespace kelompok.

---

## 3. Hasil Uji 2 & Uji 3 — Tabel 3.1 (Paket Kontrol QoS 0/1/2 & Pengukuran LWT $\Delta t$)

Log mentah tersimpan di [02_qos_packets_log.txt](file:///d:/jhk/iot%20pratikum%20kumpulan/pratikum%205/hasil_uji/02_qos_packets_log.txt) dan [03_lwt_log.txt](file:///d:/jhk/iot%20pratikum%20kumpulan/pratikum%205/hasil_uji/03_lwt_log.txt).

### Tabel 3.1 (Data Pengukuran Nyata)

| Skenario Uji | Parameter | Paket Kontrol Tercatat (Wire Log) | Hasil Pengukuran Nyata | Kesesuaian Teori |
| :--- | :--- | :--- | :--- | :--- |
| **QoS 0** | `qos=0, retain=0` | `Sending PUBLISH` $\rightarrow$ `Received PUBLISH` | `pub_ack_ms = 0.51 ms`<br>`e2e_rx_ms = 180.91 ms` | Sesuai (*At most once*, tanpa ACK) |
| **QoS 1** | `qos=1, retain=0` | `Sending PUBLISH` $\rightarrow$ `Received PUBACK` (dan `Sending PUBACK` di sisi subscriber) | `pub_ack_ms = 181.86 ms`<br>`e2e_rx_ms = 178.67 ms` | Sesuai (*At least once*, 2 langkah) |
| **QoS 2** | `qos=2, retain=0` | `Sending PUBLISH` $\rightarrow$ `Received PUBREC` $\rightarrow$ `Sending PUBREL` $\rightarrow$ `Received PUBCOMP` | `pub_ack_ms = 360.03 ms`<br>`e2e_rx_ms = 361.97 ms` | Sesuai (*Exactly once*, 4 langkah) |
| **LWT (Mode Hang)** | `Keep-Alive = 10s`, `--crash-after 15`, `willQoS=1`, `willRetain=true` | `CONNECT` (Will) $\rightarrow$ `TELEMETRY #1..#5` $\rightarrow$ `loop_stop` (hang) $\rightarrow$ broker kirim LWT `{"status":"offline","reason":"lwt"}` | $t_{crash} = \text{14:18:37.812}$<br>$t_{LWT} = \text{14:18:52.088}$<br>$\Delta t = \mathbf{14.276\text{ s}}$ | Sesuai teori MQTT 3.1.1 ($1.5 \times 10\text{ s} = 15\text{ s}$ sejak paket terakhir di `14:18:34.815`) |

### Cuplikan Log Wire QoS 0/1/2 (`02_qos_packets_log.txt`)
```text
=== MULAI UJI QOS 0 ===
[2026-11-26 14:17:56.204] [PUB-WIRE] Sending PUBLISH (d0, q0, r0, m1), 'b'unib/kelompok_01_9421ww/test/qos'', ... (71 bytes)
[2026-11-26 14:17:56.384] [SUB-WIRE] Received PUBLISH (d0, q0, r0, m0), 'unib/kelompok_01_9421ww/test/qos', ...  (71 bytes)

=== MULAI UJI QOS 1 ===
[2026-11-26 14:17:56.992] [PUB-WIRE] Sending PUBLISH (d0, q1, r0, m2), 'b'unib/kelompok_01_9421ww/test/qos'', ... (71 bytes)
[2026-11-26 14:17:57.171] [SUB-WIRE] Received PUBLISH (d0, q1, r0, m51), 'unib/kelompok_01_9421ww/test/qos', ...  (71 bytes)
[2026-11-26 14:17:57.171] [SUB-WIRE] Sending PUBACK (Mid: 51)
[2026-11-26 14:17:57.173] [PUB-WIRE] Received PUBACK (Mid: 2)

=== MULAI UJI QOS 2 ===
[2026-11-26 14:17:57.786] [PUB-WIRE] Sending PUBLISH (d0, q2, r0, m3), 'b'unib/kelompok_01_9421ww/test/qos'', ... (71 bytes)
[2026-11-26 14:17:57.966] [SUB-WIRE] Received PUBLISH (d0, q2, r0, m101), 'unib/kelompok_01_9421ww/test/qos', ...  (71 bytes)
[2026-11-26 14:17:57.966] [SUB-WIRE] Sending PUBREC (Mid: 101)
[2026-11-26 14:17:57.967] [PUB-WIRE] Received PUBREC (Mid: 3)
[2026-11-26 14:17:57.967] [PUB-WIRE] Sending PUBREL (Mid: 3)
[2026-11-26 14:17:58.146] [PUB-WIRE] Received PUBCOMP (Mid: 3)
[2026-11-26 14:17:58.148] [SUB-WIRE] Received PUBREL (Mid: 101)
[2026-11-26 14:17:58.148] [SUB-WIRE] Sending PUBCOMP (Mid: 101)
```

---

## 4. Hasil Uji 4 — Tabel 3.2 (Retained Message & Persistent Session)

Log mentah tersimpan di [04_retained_persistent_log.txt](file:///d:/jhk/iot%20pratikum%20kumpulan/pratikum%205/hasil_uji/04_retained_persistent_log.txt).

### Tabel 3.2 (Data Pengukuran Nyata)

| Skenario Uji | Konfigurasi Klien & Broker | Pesan Dikirim | Pesan Diterima Saat Connect/Reconnect | Penjelasan Teknis |
| :--- | :--- | :--- | :--- | :--- |
| **Retained Message** | Publisher kirim `qos=1, retain=True` sebelum subscriber baru terhubung | 1 pesan (`14:19:06.400`) | **1 pesan** langsung diterima saat connect (`14:19:14.414`, `[RETAIN=1] [QoS=1]`) | Broker menyimpan 1 pesan terakhir ber-flag `retain=1` untuk dikirim ke subscriber baru. |
| **Persistent Session (QoS 1)** | `client_id="lab4-pers-sub-9421ww"`, `clean_session=False`, subscribe `qos=1` | 4 pesan **QoS 1** saat subscriber offline | **4 pesan diterima** tepat saat reconnect (`14:19:54.604`, `session_present=True`) | Broker mengantrekan pesan QoS 1 selama sesi persisten klien offline. |
| **Persistent Session (QoS 0)** | `client_id="lab4-pers-sub-9421ww"`, `clean_session=False`, subscribe `qos=1` | 4 pesan **QoS 0** saat subscriber offline | **0 pesan diterima** saat reconnect | Sesuai spesifikasi MQTT 3.1.1, pesan QoS 0 tidak disimpan dalam antrean sesi offline. |

---

## 5. Yang Tinggal Anda Lakukan Saat Demo ke Asisten (GUI / Interaktif)

1. **Demo Wokwi + MQTT Explorer (Wajib Visual):**
   - Jalankan proyek `esp32_wokwi` di **VS Code (ekstensi Wokwi)** — `firmware.bin` sudah terkompilasi — atau salin `diagram.json`, `src/main.cpp`, dan `libraries.txt` ke [wokwi.com](https://wokwi.com/).
   - Hubungkan **MQTT Explorer** ke `broker.hivemq.com:1883` (`unib/kelompok_01/#`).
   - Kirim `ON` / `OFF` ke `unib/kelompok_01/node_kebun_01/cmd/pump` untuk menunjukkan kendali LED GPIO 26.
   - Putar **Potensiometer** ke `< 30%` untuk memicu **Modifikasi C6**: LED GPIO 26 menyala otomatis secara lokal dan JSON darurat masuk ke `unib/kelompok_01/node_kebun_01/alert` (`retain=false`).
2. **Mosquitto Lokal (Opsional jika asisten mewajibkan Docker lokal):**
   - PC ini belum memiliki Docker Desktop / WSL / Mosquitto terpasang. Jika diperlukan demo dengan broker lokal di PC lain atau setelah instal Docker Desktop, cukup jalankan `docker compose up -d` di folder `mosquitto/`.
