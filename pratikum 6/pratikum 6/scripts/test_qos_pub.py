#!/usr/bin/env python3
"""
Publisher Pengujian QoS 0/1/2 & Retained Message untuk Praktikum Lab-4.
Cocok untuk mengamati log PUBLISH, PUBACK, PUBREC, PUBREL, PUBCOMP di Mosquitto (Tabel 3.1).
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
    parser = argparse.ArgumentParser(description="MQTT QoS & Retain Test Publisher (Lab-4)")
    parser.add_argument("--broker", default="127.0.0.1", help="Alamat broker MQTT")
    parser.add_argument("--port", type=int, default=1883, help="Port broker MQTT")
    parser.add_argument("--topic", default="unib/kelompok_01/test/qos", help="Topik tujuan")
    parser.add_argument("--qos", type=int, choices=[0, 1, 2], default=1, help="Level QoS (0, 1, atau 2)")
    parser.add_argument("--message", default="", help="Payload pesan kustom (kosong = JSON otomatis)")
    parser.add_argument("--retain", action="store_true", help="Aktifkan flag retain=True")
    parser.add_argument("--count", type=int, default=1, help="Jumlah pesan yang dikirim")
    parser.add_argument("--interval", type=float, default=0.5, help="Jeda antar pesan (detik)")
    args = parser.parse_args()

    client = build_client(f"pub-qos{args.qos}-{int(time.time())}")
    client.connect(args.broker, args.port, keepalive=30)
    client.loop_start()

    try:
        for idx in range(1, args.count + 1):
            payload = args.message or json.dumps({
                "seq": idx,
                "qos": args.qos,
                "retain": args.retain,
                "sent_at": ts(),
            })
            info = client.publish(args.topic, payload=payload, qos=args.qos, retain=args.retain)
            info.wait_for_publish(timeout=5.0)
            print(f"[{ts()}] PUBLISHED mid={info.mid} qos={args.qos} retain={args.retain} topic='{args.topic}' payload={payload}")
            if idx < args.count:
                time.sleep(args.interval)
        time.sleep(0.3)
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
