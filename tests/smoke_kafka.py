#!/usr/bin/env python3
"""Smoke test: send 5 keyed messages to taxi.raw, read them back, print key/partition/offset.

    python3 tests/smoke_kafka.py [--set bootstrap_servers=host:port]

Needs the broker running and the topics created (scripts/kafka_start.sh, scripts/topics.py).
Leaves 5 messages in taxi.raw; rerun scripts/topics.py before a real run.
"""
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition  # noqa: E402

from common.config import load_config  # noqa: E402

cfg = load_config()
topic, run = cfg.topics.raw, uuid.uuid4().hex[:8]
conf = {"bootstrap.servers": cfg.bootstrap_servers, "log_level": 0}
keys = ["161", "236", "132", "161", "48"]  # repeated key 161 must land in the same partition

producer = Producer(conf)
failed = []
for i, key in enumerate(keys):
    producer.produce(topic, key=key, value=json.dumps({"smoke": run, "i": i}),
                     on_delivery=lambda err, msg: err and failed.append(err))
if producer.flush(15) or failed:
    sys.exit(f"ERROR: send failed ({failed or 'timeout'}). Are Kafka and the topics up?")

# assign() with no group membership: nothing is committed and no consumer group is left behind.
consumer = Consumer({**conf, "group.id": f"smoke-{run}", "enable.auto.commit": False})
meta = consumer.list_topics(topic, timeout=10).topics[topic]
consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in meta.partitions])

got, deadline = [], time.time() + 20
while len(got) < len(keys) and time.time() < deadline:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue
    if json.loads(msg.value()).get("smoke") == run:  # ignore older messages in the topic
        got.append(msg)
consumer.close()

print(f"{'key':<6}{'partition':>10}{'offset':>8}")
for m in sorted(got, key=lambda m: json.loads(m.value())["i"]):
    print(f"{m.key().decode():<6}{m.partition():>10}{m.offset():>8}")
if len(got) != len(keys):
    sys.exit(f"ERROR: read back {len(got)} of {len(keys)} messages")
print("OK: 5/5 read back")
