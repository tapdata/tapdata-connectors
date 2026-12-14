#!/usr/bin/env python3
"""Capture raw Kafka messages to JSONL for Attunity / TapData comparison.

The captured value keeps the *original message text*; downstream comparison parses
numbers with their literal text so that "42" vs 42 and "123.4500" vs "123.45"
remain distinguishable.

Requires: pip install kafka-python

Example:
    python3 capture_kafka.py --brokers localhost:19092 \
        --topic orders-attunity --out attunity.jsonl --max-messages 100
"""

import argparse
import json
import sys
import time


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--brokers", required=True, help="bootstrap servers, host:port")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--out", required=True, help="output jsonl path")
    parser.add_argument("--max-messages", type=int, default=0, help="0 means unlimited")
    parser.add_argument("--idle-timeout", type=float, default=5.0,
                        help="stop after this many seconds without new messages")
    parser.add_argument("--from-beginning", action="store_true", default=True)
    return parser.parse_args()


def main():
    args = parse_args()
    try:
        from kafka import KafkaConsumer
    except ImportError:
        print("kafka-python is required: pip install kafka-python", file=sys.stderr)
        return 2

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=[s.strip() for s in args.brokers.split(",")],
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=False,
        consumer_timeout_ms=int(args.idle_timeout * 1000),
        group_id=f"capture-{args.topic}-{int(time.time())}",
    )

    written = 0
    with open(args.out, "w", encoding="utf-8") as out:
        try:
            for record in consumer:
                key = record.key.decode("utf-8", errors="replace") if record.key else None
                value = record.value.decode("utf-8", errors="replace") if record.value else None
                out.write(json.dumps({
                    "topic": record.topic,
                    "partition": record.partition,
                    "offset": record.offset,
                    "key": key,
                    "value": value,
                }, ensure_ascii=False) + "\n")
                written += 1
                if args.max_messages and written >= args.max_messages:
                    break
        finally:
            consumer.close()

    print(f"captured {written} message(s) from {args.topic} -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
