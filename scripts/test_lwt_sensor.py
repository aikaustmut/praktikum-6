#!/usr/bin/env python3
"""
Simulator Sensor LWT untuk Tabel 3.1 Praktikum Lab-4.
Mengukur selisih waktu delta_t = t_LWT - t_crash dengan Keep-Alive 10 detik dan --crash-after 15.

Mode crash:
- hang (default): menghentikan loop_stop() agar PINGREQ tidak dikirim namun soket TCP tidak
  ditutup secara bersih. Mosquitto akan memutus klien & menembak LWT pada ~1.5 x Keep-Alive (~15s).
- kill: langsung mematikan proses (os._exit) yang menyebabkan TCP RST/FIN segera oleh OS.
"""

import argparse
import json
import os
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
    parser = argparse.ArgumentParser(description="Simulator Uji LWT & Keep-Alive (Lab-4)")
    parser.add_argument("--broker", default="127.0.0.1", help="Alamat broker MQTT")
    parser.add_argument("--port", type=int, default=1883, help="Port broker MQTT")
    parser.add_argument("--group", default="kelompok_01", help="GROUP_ID")
    parser.add_argument("--node", default="node_lwt_01", help="NODE_ID")
    parser.add_argument("--keepalive", type=int, default=10, help="Keep-Alive dalam detik (default: 10)")
    parser.add_argument("--crash-after", type=int, default=15, help="Simulasikan crash setelah N detik (default: 15)")
    parser.add_argument(
        "--crash-mode",
        choices=["hang", "kill"],
        default="hang",
        help="hang = freeze tanpa FIN/RST (ukur 1.5x Keep-Alive); kill = os._exit(1)",
    )
    args = parser.parse_args()

    status_topic = f"unib/{args.group}/{args.node}/status"
    telemetry_topic = f"unib/{args.group}/{args.node}/telemetry"

    lwt_payload = json.dumps({
        "node_id": args.node,
        "group_id": args.group,
        "status": "offline",
        "reason": "lwt",
    })

    client = build_client(f"lwt-sim-{args.node}")
    client.will_set(status_topic, payload=lwt_payload, qos=1, retain=True)

    connected_flag = False

    def on_connect(c, userdata, flags, rc, properties=None):
        nonlocal connected_flag
        connected_flag = True
        online_payload = json.dumps({
            "node_id": args.node,
            "group_id": args.group,
            "status": "online",
            "reason": "connected",
        })
        c.publish(status_topic, payload=online_payload, qos=1, retain=True)
        print(f"[{ts()}] CONNECTED keepalive={args.keepalive}s | Published ONLINE (retained) -> {status_topic}")

    client.on_connect = on_connect
    client.connect(args.broker, args.port, keepalive=args.keepalive)
    client.loop_start()

    while not connected_flag:
        time.sleep(0.1)

    start_mono = time.monotonic()
    seq = 0
    while time.monotonic() - start_mono < args.crash_after:
        seq += 1
        tel = json.dumps({
            "node_id": args.node,
            "seq": seq,
            "temp_c": 29.5,
            "elapsed_s": round(time.monotonic() - start_mono, 1),
        })
        client.publish(telemetry_topic, payload=tel, qos=0, retain=False)
        print(f"[{ts()}] TELEMETRY #{seq} -> {telemetry_topic}")
        time.sleep(3)

    t_crash = ts()
    print("=" * 78)
    print(f"[{t_crash}] >>> SIMULASI CRASH (t_crash) pada mode='{args.crash_mode}' <<<")
    print(f"Catat t_crash = {t_crash}")
    print(f"Perkiraan LWT oleh Mosquitto: t_crash + 1.5 * {args.keepalive}s = +{1.5 * args.keepalive:.1f}s")
    print("Amati terminal subscriber untuk waktu kedatangan LWT (t_LWT), lalu hitung delta_t = t_LWT - t_crash.")
    print("=" * 78)

    if args.crash_mode == "kill":
        # Keluar mendadak tanpa mengirim MQTT DISCONNECT
        os._exit(1)

    # Mode 'hang': hentikan loop PINGREQ tanpa menutup soket TCP (meniru ESP32 hang/putus jaringan)
    client.loop_stop()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        os._exit(0)


if __name__ == "__main__":
    main()
