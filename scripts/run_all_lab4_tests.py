#!/usr/bin/env python3
"""
Automated Real-Execution Lab-4 Verification Suite (Praktikum Minggu 6).
Menjalankan uji nyata terhadap broker MQTT (default: broker.hivemq.com:1883):
  1. Wildcard '+' (single-level) vs '#' (multi-level)
  2. Paket kontrol QoS 0, QoS 1, QoS 2 (wire-level log via on_log)
  3. Last Will & Testament (LWT) dengan Keep-Alive=10s & --crash-after 15 (mode hang)
  4. Retained Message & Persistent Session (clean_session=False: 4 QoS 1 vs 4 QoS 0)

Semua log mentah disimpan ke folder hasil_uji/ beserta summary.json.
"""

import argparse
import json
import os
import random
import string
import threading
import time
from datetime import datetime
from pathlib import Path

import paho.mqtt.client as mqtt


def ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def build_client(client_id: str, clean_session: bool = True) -> mqtt.Client:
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


def clear_retained(broker: str, port: int, topics: list[str], tag: str):
    c = build_client(f"cleanup-{tag}", clean_session=True)
    c.connect(broker, port, keepalive=15)
    c.loop_start()
    time.sleep(0.3)
    for t in topics:
        info = c.publish(t, payload=b"", qos=1, retain=True)
        info.wait_for_publish(timeout=5.0)
    time.sleep(0.2)
    c.loop_stop()
    c.disconnect()


def test_01_wildcard(broker: str, port: int, base_group: str, out_dir: Path, run_id: str) -> dict:
    logs: list[str] = []
    plus_msgs: list[tuple[str, str]] = []
    hash_msgs: list[tuple[str, str]] = []

    plus_topic = f"unib/{base_group}/+/telemetry"
    hash_topic = f"unib/{base_group}/#"

    plus_ready = threading.Event()
    hash_ready = threading.Event()

    sub_plus = build_client(f"lab4-sub-plus-{run_id}", clean_session=True)
    sub_hash = build_client(f"lab4-sub-hash-{run_id}", clean_session=True)

    def make_on_connect(name: str, topic: str, evt: threading.Event):
        def _on_connect(c, u, flags, rc, props=None):
            logs.append(f"[{ts()}] [{name}] CONNECTED rc={rc} -> subscribe '{topic}'")
            c.subscribe(topic, qos=1)
        return _on_connect

    def make_on_sub(name: str, evt: threading.Event):
        def _on_sub(c, u, mid, reason_codes, props=None):
            logs.append(f"[{ts()}] [{name}] SUBACK mid={mid}")
            evt.set()
        return _on_sub

    def on_msg_plus(c, u, msg):
        p = msg.payload.decode("utf-8", errors="replace")
        plus_msgs.append((msg.topic, p))
        logs.append(f"[{ts()}] [SUB-PLUS +] RX {msg.topic} -> {p}")

    def on_msg_hash(c, u, msg):
        p = msg.payload.decode("utf-8", errors="replace")
        hash_msgs.append((msg.topic, p))
        logs.append(f"[{ts()}] [SUB-HASH #] RX {msg.topic} -> {p}")

    sub_plus.on_connect = make_on_connect("SUB-PLUS +", plus_topic, plus_ready)
    sub_plus.on_subscribe = make_on_sub("SUB-PLUS +", plus_ready)
    sub_plus.on_message = on_msg_plus

    sub_hash.on_connect = make_on_connect("SUB-HASH #", hash_topic, hash_ready)
    sub_hash.on_subscribe = make_on_sub("SUB-HASH #", hash_ready)
    sub_hash.on_message = on_msg_hash

    sub_plus.connect(broker, port, keepalive=30)
    sub_hash.connect(broker, port, keepalive=30)
    sub_plus.loop_start()
    sub_hash.loop_start()

    plus_ready.wait(timeout=10)
    hash_ready.wait(timeout=10)
    time.sleep(0.5)

    pub = build_client(f"lab4-pub-wc-{run_id}", clean_session=True)
    pub.connect(broker, port, keepalive=30)
    pub.loop_start()
    time.sleep(0.3)

    test_messages = [
        (f"unib/{base_group}/node_kebun_01/telemetry", json.dumps({"node": "node_kebun_01", "temp_c": 28.5})),
        (f"unib/{base_group}/node_kebun_02/telemetry", json.dumps({"node": "node_kebun_02", "temp_c": 30.1})),
        (f"unib/{base_group}/node_kebun_01/status", json.dumps({"node": "node_kebun_01", "status": "online"})),
        (f"unib/{base_group}/node_kebun_01/alert", json.dumps({"node": "node_kebun_01", "alert": "SOIL_DRY_CRITICAL"})),
    ]

    for topic, payload in test_messages:
        info = pub.publish(topic, payload=payload, qos=1, retain=False)
        info.wait_for_publish(timeout=5)
        logs.append(f"[{ts()}] [PUB] -> {topic} | {payload}")
        time.sleep(0.2)

    time.sleep(1.5)
    pub.loop_stop()
    pub.disconnect()
    sub_plus.loop_stop()
    sub_plus.disconnect()
    sub_hash.loop_stop()
    sub_hash.disconnect()

    (out_dir / "01_wildcard_log.txt").write_text("\n".join(logs) + "\n", encoding="utf-8")
    return {
        "plus_topic": plus_topic,
        "hash_topic": hash_topic,
        "published_count": len(test_messages),
        "plus_received_count": len(plus_msgs),
        "plus_received_topics": [t for t, _ in plus_msgs],
        "hash_received_count": len(hash_msgs),
        "hash_received_topics": [t for t, _ in hash_msgs],
        "passed": len(plus_msgs) == 2 and len(hash_msgs) == 4,
    }


def test_02_qos_packets(broker: str, port: int, base_group: str, out_dir: Path, run_id: str) -> dict:
    logs: list[str] = []
    topic = f"unib/{base_group}/test/qos"

    sub_ready = threading.Event()
    rx_events = {0: threading.Event(), 1: threading.Event(), 2: threading.Event()}
    rx_records = {}

    sub = build_client(f"lab4-qos-sub-{run_id}", clean_session=True)
    pub = build_client(f"lab4-qos-pub-{run_id}", clean_session=True)

    def sub_on_log(c, u, level, buf):
        logs.append(f"[{ts()}] [SUB-WIRE] {buf}")

    def pub_on_log(c, u, level, buf):
        logs.append(f"[{ts()}] [PUB-WIRE] {buf}")

    def sub_on_connect(c, u, flags, rc, props=None):
        logs.append(f"[{ts()}] [SUB] CONNECTED rc={rc} -> subscribe '{topic}' (qos=2)")
        c.subscribe(topic, qos=2)

    def sub_on_sub(c, u, mid, rcs, props=None):
        sub_ready.set()

    def sub_on_msg(c, u, msg):
        payload_str = msg.payload.decode("utf-8", errors="replace")
        data = json.loads(payload_str)
        q = data["qos"]
        rx_records[q] = {"rx_mono": time.monotonic(), "msg_qos": msg.qos, "payload": payload_str}
        logs.append(f"[{ts()}] [SUB-APP] RX QoS={msg.qos} payload={payload_str}")
        if q in rx_events:
            rx_events[q].set()

    sub.on_log = sub_on_log
    sub.on_connect = sub_on_connect
    sub.on_subscribe = sub_on_sub
    sub.on_message = sub_on_msg

    pub.on_log = pub_on_log

    sub.connect(broker, port, keepalive=30)
    pub.connect(broker, port, keepalive=30)
    sub.loop_start()
    pub.loop_start()

    sub_ready.wait(timeout=10)
    time.sleep(0.5)

    qos_results = {}
    for q in [0, 1, 2]:
        logs.append(f"\n=== MULAI UJI QOS {q} ===")
        payload = json.dumps({"test": "qos_packets", "qos": q, "sent_at": ts()})
        t0 = time.monotonic()
        info = pub.publish(topic, payload=payload, qos=q, retain=False)
        info.wait_for_publish(timeout=8)
        t_pub_ack = time.monotonic()
        rx_events[q].wait(timeout=8)
        t_rx = rx_records.get(q, {}).get("rx_mono", t_pub_ack)
        qos_results[f"qos_{q}"] = {
            "pub_ack_ms": round((t_pub_ack - t0) * 1000.0, 2),
            "e2e_rx_ms": round((t_rx - t0) * 1000.0, 2),
            "received": q in rx_records,
            "delivered_qos": rx_records.get(q, {}).get("msg_qos"),
        }
        time.sleep(0.6)

    pub.loop_stop()
    pub.disconnect()
    sub.loop_stop()
    sub.disconnect()

    wire_text = "\n".join(logs)
    (out_dir / "02_qos_packets_log.txt").write_text(wire_text + "\n", encoding="utf-8")

    return {
        "topic": topic,
        "results": qos_results,
        "saw_puback": "PUBACK" in wire_text,
        "saw_pubrec": "PUBREC" in wire_text,
        "saw_pubrel": "PUBREL" in wire_text,
        "saw_pubcomp": "PUBCOMP" in wire_text,
        "passed": (
            qos_results["qos_0"]["received"]
            and qos_results["qos_1"]["received"]
            and qos_results["qos_2"]["received"]
            and "PUBACK" in wire_text
            and "PUBREC" in wire_text
            and "PUBREL" in wire_text
            and "PUBCOMP" in wire_text
        ),
    }


def test_03_lwt(broker: str, port: int, base_group: str, out_dir: Path, run_id: str) -> dict:
    logs: list[str] = []
    node_id = "node_lwt_01"
    status_topic = f"unib/{base_group}/{node_id}/status"
    telemetry_topic = f"unib/{base_group}/{node_id}/telemetry"

    sub_ready = threading.Event()
    online_seen = threading.Event()
    lwt_seen = threading.Event()

    lwt_info = {}

    mon = build_client(f"lab4-lwt-mon-{run_id}", clean_session=True)

    def mon_on_connect(c, u, flags, rc, props=None):
        logs.append(f"[{ts()}] [MONITOR] CONNECTED rc={rc} -> subscribe '{status_topic}'")
        c.subscribe(status_topic, qos=1)

    def mon_on_sub(c, u, mid, rcs, props=None):
        sub_ready.set()

    def mon_on_msg(c, u, msg):
        p = msg.payload.decode("utf-8", errors="replace")
        now_ts = ts()
        now_mono = time.monotonic()
        logs.append(f"[{now_ts}] [MONITOR-RX] [RETAIN={int(bool(msg.retain))}] [QoS={msg.qos}] {msg.topic} -> {p}")
        try:
            obj = json.loads(p)
        except Exception:
            obj = {}
        if obj.get("status") == "online":
            online_seen.set()
        elif obj.get("status") == "offline" and obj.get("reason") == "lwt":
            lwt_info["t_lwt_str"] = now_ts
            lwt_info["t_lwt_mono"] = now_mono
            lwt_info["payload"] = obj
            lwt_info["retain"] = bool(msg.retain)
            lwt_info["qos"] = msg.qos
            lwt_seen.set()

    mon.on_connect = mon_on_connect
    mon.on_subscribe = mon_on_sub
    mon.on_message = mon_on_msg
    mon.connect(broker, port, keepalive=30)
    mon.loop_start()
    sub_ready.wait(timeout=10)

    keepalive_sec = 10
    crash_after_sec = 15

    lwt_payload = json.dumps({
        "node_id": node_id,
        "group_id": base_group,
        "status": "offline",
        "reason": "lwt",
    })

    sensor = build_client(f"lab4-lwt-sensor-{run_id}", clean_session=True)
    sensor_connected = threading.Event()
    sensor.will_set(status_topic, payload=lwt_payload, qos=1, retain=True)

    def sensor_on_connect(c, u, flags, rc, props=None):
        online_payload = json.dumps({
            "node_id": node_id,
            "group_id": base_group,
            "status": "online",
            "reason": "connected",
        })
        c.publish(status_topic, payload=online_payload, qos=1, retain=True)
        logs.append(f"[{ts()}] [SENSOR] CONNECTED keepalive={keepalive_sec}s | Published ONLINE (retained)")
        sensor_connected.set()

    sensor.on_connect = sensor_on_connect
    sensor.connect(broker, port, keepalive=keepalive_sec)
    sensor.loop_start()
    sensor_connected.wait(timeout=10)
    online_seen.wait(timeout=10)

    # Kirim telemetri selama 15 detik (--crash-after 15)
    start_mono = time.monotonic()
    seq = 0
    while time.monotonic() - start_mono < crash_after_sec:
        seq += 1
        tel = json.dumps({"node_id": node_id, "seq": seq, "elapsed_s": round(time.monotonic() - start_mono, 2)})
        info = sensor.publish(telemetry_topic, payload=tel, qos=0, retain=False)
        info.wait_for_publish(timeout=3)
        logs.append(f"[{ts()}] [SENSOR] TELEMETRY #{seq} -> {tel}")
        remaining = crash_after_sec - (time.monotonic() - start_mono)
        if remaining > 0:
            time.sleep(min(3.0, remaining))

    # Simulasikan hang: hentikan loop PINGREQ namun tahan soket tetap terbuka
    t_crash_str = ts()
    t_crash_mono = time.monotonic()
    logs.append(f"[{t_crash_str}] [SENSOR] >>> SIMULASI CRASH (hang mode: loop_stop tanpa DISCONNECT) <<<")
    sensor.loop_stop()

    # Tunggu broker mendeteksi timeout (~1.5 * Keep-Alive = 15s) dan menembak LWT
    got_lwt = lwt_seen.wait(timeout=30.0)

    delta_t = round(lwt_info["t_lwt_mono"] - t_crash_mono, 3) if got_lwt else None
    logs.append(f"[{ts()}] [HASIL LWT] got_lwt={got_lwt} | t_crash={t_crash_str} | t_LWT={lwt_info.get('t_lwt_str')} | delta_t={delta_t}s")

    # Tutup soket sensor yang hang & bersihkan retained message di broker
    try:
        sock = sensor.socket()
        if sock:
            sock.close()
    except Exception:
        pass
    mon.loop_stop()
    mon.disconnect()
    clear_retained(broker, port, [status_topic], f"lwt-{run_id}")

    (out_dir / "03_lwt_log.txt").write_text("\n".join(logs) + "\n", encoding="utf-8")
    return {
        "keepalive_s": keepalive_sec,
        "crash_after_s": crash_after_sec,
        "t_crash": t_crash_str,
        "t_lwt": lwt_info.get("t_lwt_str"),
        "delta_t_s": delta_t,
        "lwt_payload": lwt_info.get("payload"),
        "lwt_retained": lwt_info.get("retain"),
        "passed": got_lwt and (delta_t is not None) and (8.0 <= delta_t <= 25.0),
    }


def test_04_retained_and_persistent(broker: str, port: int, base_group: str, out_dir: Path, run_id: str) -> dict:
    logs: list[str] = []
    retained_topic = f"unib/{base_group}/node_kebun_01/status_retain_test"
    session_topic = f"unib/{base_group}/node_kebun_01/session_test"

    # --- Bagian 4A: Retained Message ---
    logs.append("=== BAGIAN 4A: UJI RETAINED MESSAGE ===")
    pub = build_client(f"lab4-ret-pub-{run_id}", clean_session=True)
    pub.connect(broker, port, keepalive=30)
    pub.loop_start()
    time.sleep(0.3)

    ret_payload = json.dumps({"node_id": "node_kebun_01", "status": "online", "retain_test": True, "ts": ts()})
    info = pub.publish(retained_topic, payload=ret_payload, qos=1, retain=True)
    info.wait_for_publish(timeout=5)
    logs.append(f"[{ts()}] [PUB] Published RETAINED msg (qos=1, retain=True) -> {retained_topic}")
    pub.loop_stop()
    pub.disconnect()

    time.sleep(0.5)
    ret_rx_evt = threading.Event()
    ret_rx_data = {}

    sub_new = build_client(f"lab4-ret-newsub-{run_id}", clean_session=True)

    def on_ret_connect(c, u, flags, rc, props=None):
        logs.append(f"[{ts()}] [NEW-SUB] CONNECTED rc={rc} -> subscribe '{retained_topic}'")
        c.subscribe(retained_topic, qos=1)

    def on_ret_msg(c, u, msg):
        p = msg.payload.decode("utf-8", errors="replace")
        if not p:
            return
        ret_rx_data["retain_flag"] = bool(msg.retain)
        ret_rx_data["qos"] = msg.qos
        ret_rx_data["payload"] = p
        logs.append(f"[{ts()}] [NEW-SUB] RX [RETAIN={int(bool(msg.retain))}] [QoS={msg.qos}] {msg.topic} -> {p}")
        ret_rx_evt.set()

    sub_new.on_connect = on_ret_connect
    sub_new.on_message = on_ret_msg
    sub_new.connect(broker, port, keepalive=30)
    sub_new.loop_start()
    got_retained = ret_rx_evt.wait(timeout=8)
    sub_new.loop_stop()
    sub_new.disconnect()

    # Bersihkan retained message test
    clear_retained(broker, port, [retained_topic], f"ret-{run_id}")

    # --- Bagian 4B: Persistent Session (clean_session=False) ---
    logs.append("\n=== BAGIAN 4B: UJI PERSISTENT SESSION (clean_session=False: 4 QoS 1 vs 4 QoS 0) ===")
    persistent_cid = f"lab4-pers-sub-{run_id}"

    # Fase 1: Register persistent session
    sub_p1 = build_client(persistent_cid, clean_session=False)
    p1_sub_ack = threading.Event()
    p1_session_present = None

    def p1_on_connect(c, u, flags, rc, props=None):
        nonlocal p1_session_present
        p1_session_present = getattr(flags, "session_present", False)
        logs.append(f"[{ts()}] [PERS-FASE1] CONNECTED client_id={persistent_cid} clean_session=False session_present={p1_session_present}")
        c.subscribe(session_topic, qos=1)

    def p1_on_sub(c, u, mid, rcs, props=None):
        logs.append(f"[{ts()}] [PERS-FASE1] SUBACK '{session_topic}' qos=1")
        p1_sub_ack.set()

    sub_p1.on_connect = p1_on_connect
    sub_p1.on_subscribe = p1_on_sub
    sub_p1.connect(broker, port, keepalive=30)
    sub_p1.loop_start()
    p1_sub_ack.wait(timeout=10)
    time.sleep(0.4)
    sub_p1.loop_stop()
    sub_p1.disconnect()
    logs.append(f"[{ts()}] [PERS-FASE1] DISCONNECTED (subscriber sekarang OFFLINE)")
    time.sleep(0.8)

    # Fase 2: Publish 4 QoS 1 + 4 QoS 0 saat subscriber offline
    pub2 = build_client(f"lab4-pers-pub-{run_id}", clean_session=True)
    pub2.connect(broker, port, keepalive=30)
    pub2.loop_start()
    time.sleep(0.3)

    for i in range(1, 5):
        p = json.dumps({"batch": "qos1", "seq": i, "qos": 1, "sent_at": ts()})
        info = pub2.publish(session_topic, payload=p, qos=1, retain=False)
        info.wait_for_publish(timeout=5)
        logs.append(f"[{ts()}] [PERS-FASE2] Published QoS 1 #{i} (mid={info.mid})")
        time.sleep(0.15)

    for i in range(1, 5):
        p = json.dumps({"batch": "qos0", "seq": i, "qos": 0, "sent_at": ts()})
        info = pub2.publish(session_topic, payload=p, qos=0, retain=False)
        info.wait_for_publish(timeout=5)
        logs.append(f"[{ts()}] [PERS-FASE2] Published QoS 0 #{i}")
        time.sleep(0.15)

    pub2.loop_stop()
    pub2.disconnect()
    time.sleep(0.8)

    # Fase 3: Reconnect dengan client_id yang sama & clean_session=False
    p3_connected = threading.Event()
    p3_session_present = None
    rx_qos1 = []
    rx_qos0 = []

    sub_p3 = build_client(persistent_cid, clean_session=False)

    def p3_on_connect(c, u, flags, rc, props=None):
        nonlocal p3_session_present
        p3_session_present = getattr(flags, "session_present", False)
        logs.append(f"[{ts()}] [PERS-FASE3] RECONNECTED client_id={persistent_cid} clean_session=False session_present={p3_session_present}")
        p3_connected.set()

    def p3_on_msg(c, u, msg):
        p = msg.payload.decode("utf-8", errors="replace")
        logs.append(f"[{ts()}] [PERS-FASE3] RX [QoS={msg.qos}] {msg.topic} -> {p}")
        obj = json.loads(p)
        if obj.get("batch") == "qos1":
            rx_qos1.append(obj["seq"])
        elif obj.get("batch") == "qos0":
            rx_qos0.append(obj["seq"])

    sub_p3.on_connect = p3_on_connect
    sub_p3.on_message = p3_on_msg
    sub_p3.connect(broker, port, keepalive=30)
    sub_p3.loop_start()
    p3_connected.wait(timeout=10)

    # Tunggu pesan antrean tiba
    time.sleep(3.5)
    sub_p3.loop_stop()
    sub_p3.disconnect()

    # Bersihkan session persisten di broker agar tidak meninggalkan state
    sub_clean = build_client(persistent_cid, clean_session=True)
    sub_clean.connect(broker, port, keepalive=15)
    sub_clean.loop_start()
    time.sleep(0.4)
    sub_clean.loop_stop()
    sub_clean.disconnect()

    (out_dir / "04_retained_persistent_log.txt").write_text("\n".join(logs) + "\n", encoding="utf-8")

    return {
        "retained": {
            "received": got_retained,
            "retain_flag": ret_rx_data.get("retain_flag"),
            "qos": ret_rx_data.get("qos"),
        },
        "persistent_session": {
            "client_id": persistent_cid,
            "fase1_session_present": bool(p1_session_present),
            "fase3_session_present": bool(p3_session_present),
            "qos1_sent": 4,
            "qos1_received": len(rx_qos1),
            "qos0_sent": 4,
            "qos0_received": len(rx_qos0),
        },
        "passed": (
            got_retained
            and ret_rx_data.get("retain_flag") is True
            and bool(p3_session_present)
            and len(rx_qos1) == 4
            and len(rx_qos0) == 0
        ),
    }


def main():
    parser = argparse.ArgumentParser(description="Run all Lab-4 MQTT verification tests live.")
    parser.add_argument("--broker", default="broker.hivemq.com")
    parser.add_argument("--port", type=int, default=1883)
    args = parser.parse_args()

    run_id = "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
    base_group = f"kelompok_01_{run_id}"
    out_dir = Path(__file__).resolve().parent.parent / "hasil_uji"
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"[{ts()}] Memulai seluruh uji Lab-4 pada {args.broker}:{args.port} (namespace: unib/{base_group}/...)...")

    r1 = test_01_wildcard(args.broker, args.port, base_group, out_dir, run_id)
    print(f"[{ts()}] Uji 1 (Wildcard + vs #): passed={r1['passed']} (+={r1['plus_received_count']}/2, #={r1['hash_received_count']}/4)")

    r2 = test_02_qos_packets(args.broker, args.port, base_group, out_dir, run_id)
    print(f"[{ts()}] Uji 2 (QoS 0/1/2 Packets): passed={r2['passed']} | {r2['results']}")

    r3 = test_03_lwt(args.broker, args.port, base_group, out_dir, run_id)
    print(f"[{ts()}] Uji 3 (LWT KeepAlive=10s): passed={r3['passed']} | delta_t={r3['delta_t_s']}s")

    r4 = test_04_retained_and_persistent(args.broker, args.port, base_group, out_dir, run_id)
    print(f"[{ts()}] Uji 4 (Retained & Persistent): passed={r4['passed']} | {r4}")

    summary = {
        "executed_at": ts(),
        "broker": f"{args.broker}:{args.port}",
        "namespace": f"unib/{base_group}",
        "test_01_wildcard": r1,
        "test_02_qos_packets": r2,
        "test_03_lwt": r3,
        "test_04_retained_persistent": r4,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"[{ts()}] Selesai! Ringkasan disimpan ke {out_dir / 'summary.json'}")


if __name__ == "__main__":
    main()
