"""Deterministic single-partition input, explicit seek and replayable Parquet landing."""

import hashlib
import time
from collections import Counter
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import ValidationError

from .io import BUCKET, ROOT, atomic, client, download, put, read
from .source import Charge, encode, generate

TOPIC = "focus-v1"
CONF = {"bootstrap.servers": "redpanda:9092"}


def seed():
    events, truth = generate()
    admin = AdminClient(CONF)
    topic = admin.create_topics([NewTopic(TOPIC, 1, 1)], request_timeout=20)[TOPIC]
    try:
        topic.result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    producer = Producer(
        {
            **CONF,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "message.timeout.ms": 60000,
        }
    )
    offsets = []
    errors = []

    def done(err, msg):
        if err:
            errors.append(str(err))
        else:
            offsets.append(msg.offset())

    started = time.perf_counter()
    for obj in events:
        producer.produce(
            TOPIC, key=obj["x_EventId"], value=encode(obj), partition=0, on_delivery=done
        )
        producer.poll(0)
    remaining = producer.flush(70)
    if (
        remaining
        or errors
        or len(offsets) != len(events)
        or max(offsets) - min(offsets) + 1 != len(events)
    ):
        raise RuntimeError(f"Incomplete or interleaved batch: {remaining} pending, {errors[:2]}")
    manifest = {
        "start": min(offsets),
        "stop": max(offsets) + 1,
        "events": len(events),
        "produce_seconds": time.perf_counter() - started,
    }
    atomic(ROOT / "evaluation/truth.json", encode(truth))
    atomic(ROOT / "offsets.json", encode(manifest))
    return manifest


def consume(manifest):
    consumer = Consumer(
        {
            **CONF,
            "group.id": "pulse-reader",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    expected = manifest["start"]
    try:
        consumer.assign([TopicPartition(TOPIC, 0, expected)])
        while expected < manifest["stop"]:
            msgs = consumer.consume(min(2000, manifest["stop"] - expected), timeout=15)
            if not msgs:
                raise TimeoutError(f"Missing offset {expected}. Run make seed to refresh.")
            for msg in msgs:
                if msg.error():
                    raise KafkaException(msg.error())
                if msg.offset() != expected:
                    raise ValueError("Offset gap")
                yield expected, (msg.key() or b"").decode(errors="replace"), msg.value() or b""
                expected += 1
    finally:
        consumer.close()


def reason(raw, key=None):
    try:
        charge = Charge.model_validate_json(raw)
        if key is not None and charge.x_EventId != key:
            return "x_EventId key_mismatch"
    except ValidationError as exc:
        return "; ".join(
            ".".join(map(str, x["loc"])) + " " + x["type"] for x in exc.errors(include_input=False)
        )
    return ""


def land():
    manifest = read("offsets.json")
    store = client()
    if not store.bucket_exists(BUCKET):
        store.make_bucket(BUCKET)
    start = time.perf_counter()
    rows = []
    for offset, key, raw in consume(manifest):
        rows.append(dict(kafka_offset=offset, event_id=key, raw=raw, rejection=reason(raw, key)))
    rejected = [r for r in rows if r["rejection"]]
    batch = f"topic={TOPIC}/partition=0/first={manifest['start']}"
    files = {}
    for zone, records in [("bronze", rows), ("bronze_dlq", rejected)]:
        if not records:
            continue
        out = BytesIO()
        pq.write_table(pa.Table.from_pylist(records), out, compression="zstd")
        data = out.getvalue()
        key = f"{zone}/{batch}/events.parquet"
        put(store, key, data)
        checked = download(store, key)
        if checked != data:
            raise OSError("Bronze readback mismatch")
        files[key] = hashlib.sha256(data).hexdigest()
        atomic(ROOT / (zone + ".parquet"), checked)
    put(store, f"manifests/{manifest['start']}.json", encode(files))
    stats = {
        **manifest,
        "land_seconds": time.perf_counter() - start,
        "quarantined": len(rejected),
        "reasons": dict(Counter(r["rejection"] for r in rejected)),
    }
    atomic(ROOT / "landing.json", encode(stats))
    return stats
