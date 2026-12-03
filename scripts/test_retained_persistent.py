#!/usr/bin/env python3
"""
Pengujian Persistent Session (clean_session=False) untuk Tabel 3.2 Lab-4.
Mengirim 4 pesan QoS 1 dan 4 pesan QoS 0 saat subscriber sedang OFFLINE.
"""

import argparse
import json
import time
from datetime import datetime
import paho.mqtt.client as mqtt


def ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def build_client(client_id: str):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            clean_session=True,
            protocol=mqtt.MQTTv311,
        )
    return mqtt.Client(
        client_id=client_id,
        clean_session=True,
        protocol=mqtt.MQTTv311,
    )


def main():
    parser = argparse.ArgumentParser(description="Publisher Uji Persistent Session (4 QoS 1 vs 4 QoS 0)")
    parser.add_argument("--broker", default="127.0.0.1", help="Alamat broker MQTT")
    parser.add_argument("--port", type=int, default=1883, help="Port broker MQTT")
    parser.add_argument("--topic", default="unib/kelompok_01/node_kebun_01/session_test", help="Topik uji sesi persisten")
    args = parser.parse_args()

    client = build_client(f"pub-session-test-{int(time.time())}")
    client.connect(args.broker, args.port, keepalive=30)
    client.loop_start()
    time.sleep(0.3)

    try:
        print(f"[{ts()}] Mengirim 4 pesan QoS 1 ke '{args.topic}' (subscriber harus sudah pernah konek & sedang OFFLINE)...")
        for i in range(1, 5):
            payload = json.dumps({"batch": "qos1", "seq": i, "qos": 1, "sent_at": ts()})
            info = client.publish(args.topic, payload=payload, qos=1, retain=False)
            info.wait_for_publish(timeout=5.0)
            print(f"  [QoS 1] #{i} terkirim (mid={info.mid})")
            time.sleep(0.2)

        print(f"[{ts()}] Mengirim 4 pesan QoS 0 ke '{args.topic}'...")
        for i in range(1, 5):
            payload = json.dumps({"batch": "qos0", "seq": i, "qos": 0, "sent_at": ts()})
            info = client.publish(args.topic, payload=payload, qos=0, retain=False)
            info.wait_for_publish(timeout=5.0)
            print(f"  [QoS 0] #{i} terkirim")
            time.sleep(0.2)

        print("-" * 78)
        print("Selesai! Sekarang jalankan kembali subscriber dengan --clean-session false dan --client-id yang sama.")
        print("Hasil yang diharapkan (Tabel 3.2): 4 pesan QoS 1 diterima (antrean broker), 0 pesan QoS 0 diterima.")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
