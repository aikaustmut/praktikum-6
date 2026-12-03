#!/usr/bin/env python3
"""
Subscriber Monitor MQTT untuk Praktikum Lab-4.
Mendukung:
- Uji Wildcard single-level (+) dan multi-level (#)
- Uji Retained Message (menampilkan flag [RETAIN=1/0])
- Uji Persistent Session (--clean-session false dengan --client-id tetap)
"""

import argparse
import os
import random
import sys
from datetime import datetime
import paho.mqtt.client as mqtt


def ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def build_client(client_id: str, clean_session: bool):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            clean_session=clean_session,
            protocol=mqtt.MQTTv311,
        )
    return mqtt.Client(
        client_id=client_id,
        clean_session=clean_session,
        protocol=mqtt.MQTTv311,
    )


def main():
    parser = argparse.ArgumentParser(description="MQTT Monitor Subscriber (Lab-4)")
    parser.add_argument("--broker", default="127.0.0.1", help="Alamat broker MQTT (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=1883, help="Port broker MQTT (default: 1883)")
    parser.add_argument("--topic", default="unib/#", help="Topik / wildcard subscribe (mis. unib/+/+/telemetry atau unib/#)")
    parser.add_argument("--qos", type=int, choices=[0, 1, 2], default=1, help="QoS subscribe (default: 1)")
    parser.add_argument("--client-id", default=None, help="Client ID tetap (wajib diisi eksplisit untuk Persistent Session)")
    parser.add_argument(
        "--clean-session",
        choices=["true", "false"],
        default="true",
        help="true = sesi bersih, false = persistent session (default: true)",
    )
    args = parser.parse_args()

    clean_session = args.clean_session == "true"
    client_id = args.client_id or (
        f"monitor-lab4-{os.getpid()}-{random.randint(100, 999)}"
        if clean_session
        else "monitor-lab4-persistent"
    )
    client = build_client(client_id, clean_session)

    def on_connect(client_obj, userdata, flags, reason_code, properties=None):
        session_present = getattr(flags, "session_present", flags.get("session present", 0) if isinstance(flags, dict) else 0)
        print(f"[{ts()}] CONNECTED rc={reason_code} | client_id={client_id} | clean_session={clean_session} | session_present={session_present}")
        client_obj.subscribe(args.topic, qos=args.qos)
        print(f"[{ts()}] SUBSCRIBED topic='{args.topic}' qos={args.qos}")
        print("-" * 78)

    def on_message(client_obj, userdata, msg):
        try:
            payload_str = msg.payload.decode("utf-8", errors="replace")
        except Exception:
            payload_str = repr(msg.payload)
        print(f"[{ts()}] [RETAIN={int(bool(msg.retain))}] [QoS={msg.qos}] {msg.topic} -> {payload_str}")

    def on_disconnect(client_obj, userdata, disconnect_flags, reason_code=0, properties=None):
        print(f"[{ts()}] DISCONNECTED rc={reason_code}")

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    print(f"[{ts()}] Menghubungkan ke {args.broker}:{args.port} ...")
    client.connect(args.broker, args.port, keepalive=30)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print(f"\n[{ts()}] Dihentikan oleh pengguna (Ctrl+C). Disconnecting...")
        client.disconnect()
        sys.exit(0)


if __name__ == "__main__":
    main()
