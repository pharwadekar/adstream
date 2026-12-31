"""Replay the timeline into Kafka.

Run with ``uv run python -m services.replay``. Press Ctrl+C to pause and run the
same command again to continue from that point.
"""

import argparse
import signal
from collections.abc import Sequence
from itertools import islice
from pathlib import Path
from threading import Event

from confluent_kafka import KafkaException

from services.replay import publisher
from services.replay.pacing import FixedRate, Pacer, Schedule, SpeedUp
from services.replay.runner import Runner
from services.replay.source import SourceError, Timeline

DEFAULT_TIMELINE = Path("data/timeline/full.parquet")


def positive(text: str) -> float:
    value = float(text)
    if not 0 < value < float("inf"):
        raise argparse.ArgumentTypeError("must be above 0")
    return value


def parse(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay the event timeline into Kafka.")
    parser.add_argument("--timeline", type=Path, default=DEFAULT_TIMELINE)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    pace = parser.add_mutually_exclusive_group()
    pace.add_argument("--rate", type=positive, default=1000, help="events per second")
    pace.add_argument("--speed", type=positive, help="event seconds per real second")
    parser.add_argument("--limit", type=int, help="stop after this many events")
    return parser.parse_args(argv)


def replay(args: argparse.Namespace, stop: Event) -> None:
    timeline = Timeline(args.timeline)
    # Connecting first makes Kafka reject any earlier replay that is still
    # running, so the checkpoint cannot move after it has been read.
    connection = publisher.connect(args.bootstrap_servers)
    checkpoint = publisher.read_checkpoint(args.bootstrap_servers)
    if checkpoint and checkpoint.timeline_id != timeline.id:
        raise SourceError(
            "Kafka holds events from a different timeline, run: uv run python -m tools.topics reset"
        )
    start = checkpoint.next_sequence if checkpoint else 0
    if start >= timeline.total:
        print("the whole timeline has been published, reset the topics to start over")
        return

    print(f"starting at event {start:,} of {timeline.total:,}", flush=True)
    schedule: Schedule = SpeedUp(args.speed) if args.speed else FixedRate(args.rate)
    runner = Runner(connection, Pacer(schedule), timeline.id, stop.is_set)
    runner.run(islice(timeline.rows(start), args.limit))


def main(argv: Sequence[str] | None = None) -> int:
    args = parse(argv)
    stop = Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stop.set())
    try:
        replay(args, stop)
    except (KafkaException, SourceError) as error:
        print(f"error: {error}")
        return 1
    if stop.is_set():
        print("paused, run the same command to continue")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
