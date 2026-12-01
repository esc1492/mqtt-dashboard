#!/usr/bin/env python3
"""ESP32-S3 텔레메트리 시뮬레이터.

하드웨어 없이 대시보드를 검증할 때 사용합니다.

    python simulate.py                         # 127.0.0.1:1883, sim/esp32/sensor1/telemetry
    python simulate.py --topic sim/esp32/device01/telemetry --interval 1
    python simulate.py --host 192.168.0.42 --username mqttuser --password ****
"""

from __future__ import annotations

import argparse
import json
import random
import time

import paho.mqtt.client as mqtt


def build_client(client_id: str):
    try:
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    except AttributeError:  # paho-mqtt 1.x
        return mqtt.Client(client_id=client_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="ESP32-S3 MQTT telemetry simulator")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--topic", default="sim/esp32/sensor1/telemetry")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--username")
    parser.add_argument("--password")
    args = parser.parse_args()

    client = build_client("esp32-s3-sim")
    if args.username:
        client.username_pw_set(args.username, args.password)

    client.connect(args.host, args.port, keepalive=60)
    client.loop_start()

    print(f"publish -> {args.host}:{args.port} / {args.topic} (every {args.interval}s)")
    print("Ctrl+C to stop\n")

    # 실제 센서처럼 완만하게 움직이는 random walk (매번 새 난수 X)
    temperature = 25.0
    humidity = 50.0

    seq = 0
    try:
        while True:
            seq += 1
            temperature = min(35.0, max(15.0, temperature + random.uniform(-0.25, 0.25)))
            humidity = min(85.0, max(25.0, humidity + random.uniform(-0.6, 0.6)))

            payload = {
                "device": "esp32-s3-01",
                "seq": seq,
                "temperature": round(temperature, 1),
                "humidity": round(humidity, 1),
                "uptime_s": int(seq * args.interval),
            }
            info = client.publish(args.topic, json.dumps(payload), qos=1)
            info.wait_for_publish(timeout=5)
            print(json.dumps(payload, ensure_ascii=False))
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
