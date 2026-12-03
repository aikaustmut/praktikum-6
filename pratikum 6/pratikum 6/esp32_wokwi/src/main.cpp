/**
 * Praktikum IoT Minggu 6 (Lab-4) - ESP32 Smart Irrigation Node (Wokwi + MQTT)
 *
 * Fitur Utama:
 * 1. Pembacaan sensor suhu & kelembaban udara DHT22 (GPIO 4).
 * 2. Pembacaan sensor kelembaban tanah via Potensiometer ADC1 (GPIO 34 -> 0-100%).
 * 3. Kendali aktuator pompa irigasi (LED pada GPIO 26) via MQTT + Failsafe lokal.
 * 4. MQTT PubSubClient dengan buffer 512 byte, koneksi non-blocking, LWT (QoS 1,
 *    Retained, status="offline", reason="lwt"), status "online" (Retained), dan
 *    otomatis re-subscribe topik perintah pompa saat reconnect.
 * 5. Modifikasi Level C6:
 *    Jika soil_moisture_pct < 30.0%, node otomatis memublikasikan JSON darurat
 *    ke unib/<GROUP_ID>/<NODE_ID>/alert (retain=false) dan menyalakan LED pompa
 *    (GPIO 26) secara lokal meskipun tidak ada perintah dari server/broker.
 */

#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <ArduinoJson.h>

// ============================================================================
// KONFIGURASI IDENTITAS & JARINGAN (Sesuaikan GROUP_ID agar tidak bentrok)
// ============================================================================
const char* GROUP_ID = "kelompok_01";
const char* NODE_ID  = "node_kebun_01";

// Kredensial WiFi Simulator Wokwi
const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASS = "";

// Pengaturan Broker MQTT:
// 0 = Publik broker.hivemq.com (default untuk Wokwi Web)
// 1 = Broker Mosquitto Lokal (gunakan IP LAN PC atau host.wokwi.internal di VS Code)
#define USE_LOCAL_BROKER 0

#if USE_LOCAL_BROKER
const char* MQTT_BROKER = "192.168.1.100";  // Ganti dengan IP PC Mosquitto lokal Anda
const uint16_t MQTT_PORT = 1883;
#else
const char* MQTT_BROKER = "broker.hivemq.com";
const uint16_t MQTT_PORT = 1883;
#endif

// ============================================================================
// DEFINISI PIN HARDWARE
// ============================================================================
constexpr uint8_t PIN_DHT      = 4;   // DHT22 Data (SDA)
constexpr uint8_t PIN_SOIL_POT = 34;  // Potensiometer ADC1_CH6 (input-only)
constexpr uint8_t PIN_PUMP_LED = 26;  // Aktuator Pompa Irigasi (LED + resistor 220 ohm)
constexpr uint8_t DHT_TYPE     = DHT22;

// ============================================================================
// PARAMETER TIMING & AMBANG BATAS C6
// ============================================================================
constexpr float         SOIL_DRY_THRESHOLD_PCT   = 30.0f;   // Ambang batas kering C6 (%)
constexpr unsigned long WIFI_RETRY_INTERVAL_MS   = 5000UL;  // Interval reconnect WiFi non-blocking
constexpr unsigned long MQTT_RETRY_INTERVAL_MS   = 5000UL;  // Interval reconnect MQTT non-blocking
constexpr unsigned long SOIL_SAMPLE_INTERVAL_MS  = 500UL;   // Sampling cepat agar C6 responsif
constexpr unsigned long TELEMETRY_INTERVAL_MS    = 5000UL;  // Interval kirim telemetri JSON
constexpr unsigned long ALERT_REPEAT_INTERVAL_MS = 10000UL; // Interval pengulangan alert C6 saat masih kering
constexpr uint16_t      MQTT_BUFFER_BYTES        = 512;     // Wajib >= 512 untuk JSON payload
constexpr uint16_t      MQTT_KEEPALIVE_SEC       = 15;      // Keep-Alive 15 detik

// ============================================================================
// OBJEK GLOBAL & STATE APLIKASI
// ============================================================================
WiFiClient   wifiClient;
PubSubClient mqtt(wifiClient);
DHT          dht(PIN_DHT, DHT_TYPE);

// String topik MQTT terisolasi: unib/<GROUP_ID>/<NODE_ID>/...
String topicTelemetry;
String topicStatus;
String topicCmdPump;
String topicAlert;
String mqttClientId;

// Timestamp non-blocking (millis)
unsigned long lastWifiAttemptMs  = 0;
unsigned long lastMqttAttemptMs  = 0;
unsigned long lastSoilReadMs     = 0;
unsigned long lastTelemetryMs    = 0;
unsigned long lastAlertPublishMs = 0;

// State sensor & aktuator
int   latestSoilAdc       = 0;
float latestSoilPct       = 50.0f;
bool  remotePumpRequested = false;  // Perintah terakhir dari MQTT (ON/OFF)
bool  localDryFailsafe    = false;  // Status aktif modifikasi C6 (tanah < 30%)
bool  actualPumpOn        = false;  // Kondisi aktual GPIO 26

// ============================================================================
// FUNGSI HELPER AKTUATOR & SENSOR
// ============================================================================

/**
 * Menerapkan state akhir ke GPIO 26.
 * Logika OR: Pompa menyala jika diminta oleh perintah remote ATAU failsafe C6 aktif.
 */
void applyPumpOutput() {
    actualPumpOn = remotePumpRequested || localDryFailsafe;
    digitalWrite(PIN_PUMP_LED, actualPumpOn ? HIGH : LOW);
}

/**
 * Membaca nilai ADC rata-rata dari GPIO 34 (12-bit: 0..4095)
 * lalu mengonversinya menjadi persentase kelembaban tanah 0.0 - 100.0%.
 */
void readSoilMoisture() {
    constexpr int SAMPLES = 5;
    long adcSum = 0;
    for (int i = 0; i < SAMPLES; i++) {
        adcSum += analogRead(PIN_SOIL_POT);
    }
    latestSoilAdc = static_cast<int>(adcSum / SAMPLES);
    latestSoilPct = (static_cast<float>(latestSoilAdc) / 4095.0f) * 100.0f;
    if (latestSoilPct < 0.0f) latestSoilPct = 0.0f;
    if (latestSoilPct > 100.0f) latestSoilPct = 100.0f;
}

// ============================================================================
// FUNGSI PUBLIKASI MQTT (STATUS, TELEMETRI, DAN ALERT C6)
// ============================================================================

/**
 * Memublikasikan status node "online" dengan flag retained=true
 * agar subscriber baru langsung mengetahui kondisi perangkat terkini.
 */
void publishOnlineStatus() {
    JsonDocument doc;
    doc["node_id"]  = NODE_ID;
    doc["group_id"] = GROUP_ID;
    doc["status"]   = "online";
    doc["reason"]   = "connected";
    doc["uptime_s"] = millis() / 1000UL;

    char payload[256];
    size_t len = serializeJson(doc, payload, sizeof(payload));

    bool ok = mqtt.publish(topicStatus.c_str(), reinterpret_cast<const uint8_t*>(payload), len, true);
    Serial.printf("[MQTT] Publish ONLINE (retain=true) -> %s | hasil=%s\n",
                  topicStatus.c_str(), ok ? "OK" : "GAGAL");
}

/**
 * Modifikasi Level C6:
 * Memublikasikan pesan darurat JSON ke topik unib/<GROUP_ID>/<NODE_ID>/alert
 * dengan flag retain=false ketika soil_moisture_pct < 30.0%.
 */
void publishDrySoilAlertC6() {
    if (!mqtt.connected()) {
        Serial.println("[C6-ALERT] Offline dari broker, pompa lokal TETAP ON (failsafe aktif).");
        return;
    }

    JsonDocument doc;
    doc["node_id"]           = NODE_ID;
    doc["group_id"]          = GROUP_ID;
    doc["alert_type"]        = "SOIL_DRY_CRITICAL";
    doc["severity"]          = "HIGH";
    doc["soil_moisture_pct"] = roundf(latestSoilPct * 10.0f) / 10.0f;
    doc["threshold_pct"]     = SOIL_DRY_THRESHOLD_PCT;
    doc["action_taken"]      = "LOCAL_PUMP_ON";
    doc["uptime_s"]          = millis() / 1000UL;
    doc["message"]           = "Peringatan C6: Kelembaban tanah < 30%! Pompa irigasi dinyalakan otomatis.";

    char payload[384];
    size_t len = serializeJson(doc, payload, sizeof(payload));

    // Wajib retain=false sesuai spesifikasi Level C6
    bool ok = mqtt.publish(topicAlert.c_str(), reinterpret_cast<const uint8_t*>(payload), len, false);
    Serial.printf("[C6-ALERT] Publish ALERT (retain=false) -> %s | soil=%.1f%% | hasil=%s\n",
                  topicAlert.c_str(), latestSoilPct, ok ? "OK" : "GAGAL");
}

/**
 * Evaluasi kondisi Level C6 setiap siklus pembacaan tanah.
 * Berjalan secara lokal dan non-blocking tanpa bergantung pada koneksi MQTT.
 */
void evaluateDrySoilFailsafeC6() {
    unsigned long now = millis();

    if (latestSoilPct < SOIL_DRY_THRESHOLD_PCT) {
        bool justTriggered = !localDryFailsafe;
        localDryFailsafe = true;
        applyPumpOutput();

        if (justTriggered) {
            Serial.printf("[C6-FAILSAFE] AKTIF! Soil=%.1f%% (< %.1f%%) -> LED Pompa GPIO %d ON lokal.\n",
                          latestSoilPct, SOIL_DRY_THRESHOLD_PCT, PIN_PUMP_LED);
            publishDrySoilAlertC6();
            lastAlertPublishMs = now;
        } else if (now - lastAlertPublishMs >= ALERT_REPEAT_INTERVAL_MS) {
            // Kirim ulang alert periodik selama tanah masih di bawah 30%
            publishDrySoilAlertC6();
            lastAlertPublishMs = now;
        }
    } else if (localDryFailsafe) {
        // Pemulihan kondisi normal ketika kelembaban tanah >= 30.0%
        localDryFailsafe = false;
        applyPumpOutput();
        Serial.printf("[C6-FAILSAFE] PULIH (Soil=%.1f%% >= %.1f%%). Pompa mengikuti perintah remote (%s).\n",
                      latestSoilPct, SOIL_DRY_THRESHOLD_PCT, remotePumpRequested ? "ON" : "OFF");
    }
}

/**
 * Memublikasikan data telemetri DHT22, kelembaban tanah, dan status pompa.
 */
void publishTelemetry() {
    if (!mqtt.connected()) {
        return;
    }

    float tempC = dht.readTemperature();
    float humPct = dht.readHumidity();

    JsonDocument doc;
    doc["node_id"]           = NODE_ID;
    doc["group_id"]          = GROUP_ID;
    doc["soil_adc"]          = latestSoilAdc;
    doc["soil_moisture_pct"] = roundf(latestSoilPct * 10.0f) / 10.0f;
    doc["pump_state"]        = actualPumpOn ? "ON" : "OFF";
    doc["pump_mode"]         = localDryFailsafe ? "LOCAL_FAILSAFE_C6" : "REMOTE_CMD";
    doc["uptime_s"]          = millis() / 1000UL;

    if (!isnan(tempC)) {
        doc["temperature_c"] = roundf(tempC * 10.0f) / 10.0f;
    } else {
        doc["temperature_c"] = nullptr;
    }

    if (!isnan(humPct)) {
        doc["humidity_pct"] = roundf(humPct * 10.0f) / 10.0f;
    } else {
        doc["humidity_pct"] = nullptr;
    }

    char payload[448];
    size_t len = serializeJson(doc, payload, sizeof(payload));

    bool ok = mqtt.publish(topicTelemetry.c_str(), reinterpret_cast<const uint8_t*>(payload), len, false);
    Serial.printf("[TELEMETRY] -> %s | T=%.1fC H=%.1f%% Soil=%.1f%% Pump=%s (%s) | %s\n",
                  topicTelemetry.c_str(),
                  isnan(tempC) ? -1.0f : tempC,
                  isnan(humPct) ? -1.0f : humPct,
                  latestSoilPct,
                  actualPumpOn ? "ON" : "OFF",
                  localDryFailsafe ? "C6" : "CMD",
                  ok ? "OK" : "GAGAL");
}

// ============================================================================
// CALLBACK PESAN MASUK MQTT (PERINTAH POMPA)
// ============================================================================

void mqttCallback(char* topic, byte* payload, unsigned int length) {
    // Salin payload secara aman menjadi String berakhiran null
    String msg;
    msg.reserve(length + 1);
    for (unsigned int i = 0; i < length; i++) {
        msg += static_cast<char>(payload[i]);
    }
    msg.trim();

    Serial.printf("[MQTT-RX] Topik: %s | Payload: %s\n", topic, msg.c_str());

    if (String(topic) != topicCmdPump) {
        return;
    }

    // Dukung format teks langsung ("ON" / "OFF") maupun JSON ({"state":"ON"} / {"pump":"ON"})
    String cmdUpper = msg;
    cmdUpper.toUpperCase();

    bool parsedValid = false;
    bool requestedOn = remotePumpRequested;

    if (cmdUpper == "ON" || cmdUpper == "1" || cmdUpper == "TRUE") {
        requestedOn = true;
        parsedValid = true;
    } else if (cmdUpper == "OFF" || cmdUpper == "0" || cmdUpper == "FALSE") {
        requestedOn = false;
        parsedValid = true;
    } else if (msg.startsWith("{")) {
        JsonDocument doc;
        DeserializationError err = deserializeJson(doc, msg);
        if (!err) {
            const char* val = doc["state"] | doc["pump"] | doc["cmd"] | "";
            String valUpper = String(val);
            valUpper.trim();
            valUpper.toUpperCase();
            if (valUpper == "ON" || valUpper == "1" || valUpper == "TRUE") {
                requestedOn = true;
                parsedValid = true;
            } else if (valUpper == "OFF" || valUpper == "0" || valUpper == "FALSE") {
                requestedOn = false;
                parsedValid = true;
            }
        }
    }

    if (!parsedValid) {
        Serial.println("[CMD] Perintah pompa tidak dikenali. Gunakan 'ON' atau 'OFF'.");
        return;
    }

    remotePumpRequested = requestedOn;
    applyPumpOutput();

    if (!requestedOn && localDryFailsafe) {
        Serial.println("[CMD] Perintah OFF diterima, tetapi pompa TETAP ON karena failsafe C6 (tanah < 30%).");
    } else {
        Serial.printf("[CMD] Pompa remote di-set: %s | GPIO %d = %s\n",
                      remotePumpRequested ? "ON" : "OFF",
                      PIN_PUMP_LED,
                      actualPumpOn ? "HIGH" : "LOW");
    }

    // Segera laporkan perubahan state pompa melalui telemetri
    publishTelemetry();
}

// ============================================================================
// KONEKSI NON-BLOCKING WIFI & MQTT
// ============================================================================

void handleWiFiNonBlocking() {
    if (WiFi.status() == WL_CONNECTED) {
        return;
    }

    unsigned long now = millis();
    if (now - lastWifiAttemptMs >= WIFI_RETRY_INTERVAL_MS || lastWifiAttemptMs == 0) {
        lastWifiAttemptMs = now;
        Serial.printf("[WiFi] Menghubungkan ke SSID '%s'...\n", WIFI_SSID);
        WiFi.mode(WIFI_STA);
        WiFi.begin(WIFI_SSID, WIFI_PASS);
    }
}

void handleMqttNonBlocking() {
    if (WiFi.status() != WL_CONNECTED) {
        return;
    }

    if (mqtt.connected()) {
        mqtt.loop();
        return;
    }

    unsigned long now = millis();
    if (now - lastMqttAttemptMs < MQTT_RETRY_INTERVAL_MS && lastMqttAttemptMs != 0) {
        return;
    }
    lastMqttAttemptMs = now;

    // Siapkan payload LWT JSON (willQoS=1, willRetain=true)
    JsonDocument lwtDoc;
    lwtDoc["node_id"]  = NODE_ID;
    lwtDoc["group_id"] = GROUP_ID;
    lwtDoc["status"]   = "offline";
    lwtDoc["reason"]   = "lwt";

    char lwtPayload[192];
    serializeJson(lwtDoc, lwtPayload, sizeof(lwtPayload));

    Serial.printf("[MQTT] Menghubungkan ke %s:%u sebagai '%s'...\n",
                  MQTT_BROKER, MQTT_PORT, mqttClientId.c_str());

    // Parameter connect PubSubClient:
    // connect(id, willTopic, willQos, willRetain, willMessage)
    bool connected = mqtt.connect(
        mqttClientId.c_str(),
        topicStatus.c_str(),
        1,     // willQoS = 1
        true,  // willRetain = true
        lwtPayload
    );

    if (connected) {
        Serial.printf("[MQTT] Terhubung! IP ESP32: %s\n", WiFi.localIP().toString().c_str());

        // 1. Publikasikan status "online" (Retained) untuk menimpa LWT lama
        publishOnlineStatus();

        // 2. Otomatis re-subscribe ke topik perintah pompa (QoS 1)
        bool subOk = mqtt.subscribe(topicCmdPump.c_str(), 1);
        Serial.printf("[MQTT] Re-subscribe ke '%s' (QoS 1): %s\n",
                      topicCmdPump.c_str(), subOk ? "OK" : "GAGAL");

        // 3. Jika kondisi C6 sedang aktif saat reconnect, segera kirim alert
        if (localDryFailsafe) {
            publishDrySoilAlertC6();
            lastAlertPublishMs = millis();
        }
    } else {
        Serial.printf("[MQTT] Gagal konek (rc=%d). Coba lagi dalam %lu ms (non-blocking).\n",
                      mqtt.state(), MQTT_RETRY_INTERVAL_MS);
    }
}

// ============================================================================
// SETUP & LOOP UTAMA
// ============================================================================

void setup() {
    Serial.begin(115200);
    delay(200);

    Serial.println("\n==========================================================");
    Serial.println("  ESP32 Smart Irrigation Lab-4 (Wokwi + MQTT + Level C6)  ");
    Serial.println("==========================================================");

    // Inisialisasi pin I/O
    pinMode(PIN_PUMP_LED, OUTPUT);
    digitalWrite(PIN_PUMP_LED, LOW);
    analogReadResolution(12);  // Resolusi ADC 0..4095

    dht.begin();

    // Susun namespace topik terisolasi per kelompok
    String baseTopic = String("unib/") + GROUP_ID + "/" + NODE_ID;
    topicTelemetry   = baseTopic + "/telemetry";
    topicStatus      = baseTopic + "/status";
    topicCmdPump     = baseTopic + "/cmd/pump";
    topicAlert       = baseTopic + "/alert";

    // Client ID unik berdasarkan MAC eFuse ESP32
    uint64_t chipId = ESP.getEfuseMac();
    mqttClientId = String("esp32-") + GROUP_ID + "-" + String(static_cast<uint32_t>(chipId & 0xFFFFFF), HEX);

    // Konfigurasi wajib PubSubClient
    mqtt.setServer(MQTT_BROKER, MQTT_PORT);
    mqtt.setBufferSize(MQTT_BUFFER_BYTES);  // Wajib 512 byte
    mqtt.setKeepAlive(MQTT_KEEPALIVE_SEC);
    mqtt.setCallback(mqttCallback);

    Serial.printf("Broker      : %s:%u\n", MQTT_BROKER, MQTT_PORT);
    Serial.printf("Client ID   : %s\n", mqttClientId.c_str());
    Serial.printf("Telemetry   : %s\n", topicTelemetry.c_str());
    Serial.printf("Status (LWT): %s\n", topicStatus.c_str());
    Serial.printf("Cmd Pump    : %s\n", topicCmdPump.c_str());
    Serial.printf("Alert (C6)  : %s\n", topicAlert.c_str());
    Serial.println("----------------------------------------------------------");

    // Mulai koneksi WiFi awal
    handleWiFiNonBlocking();
}

void loop() {
    unsigned long now = millis();

    // 1. Kelola koneksi WiFi & MQTT secara non-blocking
    handleWiFiNonBlocking();
    handleMqttNonBlocking();

    // 2. Sampling kelembaban tanah & evaluasi failsafe lokal Level C6 setiap 500 ms
    if (now - lastSoilReadMs >= SOIL_SAMPLE_INTERVAL_MS) {
        lastSoilReadMs = now;
        readSoilMoisture();
        evaluateDrySoilFailsafeC6();
    }

    // 3. Publikasi telemetri berkala setiap 5000 ms
    if (now - lastTelemetryMs >= TELEMETRY_INTERVAL_MS) {
        lastTelemetryMs = now;
        publishTelemetry();
    }
}
