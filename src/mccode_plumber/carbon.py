"""Receive the services' metrics: a minimal Carbon (Graphite plaintext) listener.

kafka-to-nexus, the EFUs and the forwarder can each send ``name value unixtime`` lines
over TCP. `CarbonListener` keeps the latest value of every name, which is enough to

- hold a replay back until the file-writer has read what the EFUs produced
  (`WriterGate`): Kafka deletes what nobody has read once a topic outgrows its
  retention, and a writer slower than the replay then loses whole scan points;
- report, once a replay is over, the error counters that say data were lost on the way
  (`error_summary`), which nothing else would tell.

The listener takes the EFUs' default Carbon address, so they report to it untold; the
writer and the forwarder are told it when plumber starts them.
"""
from __future__ import annotations

import re
import socketserver
import threading

CARBON_HOST = '127.0.0.1'
#: The EFUs' default Graphite port
CARBON_PORT = 2003
CARBON_ADDRESS = f'{CARBON_HOST}:{CARBON_PORT}'

#: Counters that are zero in a replay that lost nothing, by the end of their names
ERROR_COUNTERS = (
    # kafka-to-nexus, per topic partition: offsets that jump were deleted unread
    r'\.partition_\d+\.(bad_offsets|kafka_errors|flatbuffer_errors(\.[a-z_]+)?)$',
    r'\.stream\.writer\.(write_errors|error_unknown)$',
    # EFUs
    r'\.receive\.(dropped|fifo_seq_errors)$',
    r'\.parser\.essheader\.errors\.[a-z_]+$',
    # but not no_data: a paced replay announces each pulse to every EFU with a packet
    # that holds no readouts, which the cbm EFU counts there
    r'\.parser\.readout\.(errors\.(?!no_data$)[a-z_]+|error_[a-z_]+)$',
    r'\.readouts\.errors\.[a-z_]+$',
    r'\.geometry\.(outside_tube|pos_low|pos_high|calib_group_errors)$',
    r'\.events\.timestamp\.(prev)?tof\.(negative|high)$',
    r'\.producer\..+\.(error\.[a-z_]+|produce_errors)$',
    # forwarder
    r'\.(processing_errors|send_buffer_errors_total|send_delivery_errors_total)$',
)


class CarbonListener:
    """Keep the latest value of every metric sent to ``host:port``, until `close`."""

    def __init__(self, host: str = CARBON_HOST, port: int = CARBON_PORT):
        self._values: dict[str, float] = {}
        self._lock = threading.Lock()
        store = self._store

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                for line in self.rfile:
                    store(line)

        class Server(socketserver.ThreadingTCPServer):
            daemon_threads = True
            allow_reuse_address = True

        self._server = Server((host, port), Handler)
        self.address = '{}:{}'.format(*self._server.server_address[:2])
        threading.Thread(target=self._server.serve_forever, name='carbon',
                         daemon=True).start()

    def _store(self, line: bytes) -> None:
        parts = line.split()
        if len(parts) != 3:
            return
        try:
            value = float(parts[1])
        except ValueError:
            return
        with self._lock:
            self._values[parts[0].decode(errors='replace')] = value

    def matching(self, pattern: str) -> dict[str, float]:
        """The latest value of every name ``pattern`` is found in."""
        found = re.compile(pattern).search
        with self._lock:
            return {name: v for name, v in self._values.items() if found(name)}

    def forget(self, pattern: str) -> None:
        found = re.compile(pattern).search
        with self._lock:
            for name in [name for name in self._values if found(name)]:
                del self._values[name]

    def errors(self) -> dict[str, float]:
        return self.matching('|'.join(f'(?:{p})' for p in ERROR_COUNTERS))

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def open_listener(host: str = CARBON_HOST, port: int = CARBON_PORT):
    """A `CarbonListener`, or None -- with the reason printed -- if the port is taken."""
    try:
        return CarbonListener(host, port)
    except OSError as error:
        print(f'Not listening for service metrics on {host}:{port}: {error}; the replay '
              f'will not wait for the file-writer, and lost data go unreported')
        return None


def error_summary(before: dict[str, float], after: dict[str, float]) -> list[str]:
    """One line per error counter that went up between two `CarbonListener.errors`.

    An EFU counts from its start, a writer from its job's: a counter lower than before
    was started again, and all of it is new.
    """
    lines = []
    for name in sorted(after):
        was = before.get(name, 0.0)
        new = after[name] - was if after[name] >= was else after[name]
        if new > 0:
            lines.append(f'{name} +{new:g}')
    return lines


class WriterGate:
    """Hold a replay back while the file-writer has more than ``budget`` messages unread.

    Unread is what the EFUs added to ``topics`` since this was made, less what the
    writer reports it received from them. The writer reports every 10 s, so what it has
    read is never overestimated and nor is the room left: a gate passed is safe.

    ``stall`` seconds without the writer reading anything, while held, give up waiting:
    a writer that died, or never reports, would hold the replay for ever.
    """

    def __init__(self, listener: CarbonListener, broker: str, topics, budget: int,
                 stall: float = 300.0, poll: float = 1.0, offsets=None, clock=None,
                 sleep=None):
        import time
        self.listener = listener
        self.topics = list(topics)
        self.budget = budget
        self.stall = stall
        self.poll = poll
        self._offsets = offsets or _end_offsets_reader(broker)
        self._clock = clock or time.monotonic
        self._sleep = sleep or time.sleep
        # a previous job's counts linger until this job's first report
        for topic in self.topics:
            listener.forget(_received_pattern(topic))
        self._start = self._offsets(self.topics)

    def received(self) -> int:
        return int(sum(sum(self.listener.matching(_received_pattern(t)).values())
                       for t in self.topics))

    def unread(self) -> int:
        end = self._offsets(self.topics)
        produced = sum(end[t] - self._start[t] for t in self.topics)
        return max(0, produced - self.received())

    def wait(self, budget: int | None = None) -> bool:
        """Return once at most ``budget`` messages are unread; False if it gave up."""
        budget = self.budget if budget is None else budget
        unread = self.unread()
        if unread <= budget:
            return True
        print(f'Waiting for the file-writer: {unread} message(s) unread')
        received, since = self.received(), self._clock()
        while (unread := self.unread()) > budget:
            if (now := self.received()) != received:
                received, since = now, self._clock()
            elif self._clock() - since > self.stall:
                print(f'The file-writer read nothing for {self.stall:g} s with {unread} '
                      f'message(s) unread -- no longer waiting for it')
                return False
            self._sleep(self.poll)
        print(f'File-writer caught up ({unread} unread)')
        return True


def _received_pattern(topic: str) -> str:
    return rf'\.{re.escape(topic)}\.partition_\d+\.received$'


def _end_offsets_reader(broker: str):
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({'bootstrap.servers': broker, 'group.id': 'mp-writer-gate',
                         'enable.auto.commit': False})

    def end_offsets(topics) -> dict[str, int]:
        return {t: consumer.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1]
                for t in topics}
    return end_offsets


def set_retention(broker: str, topics, retention_bytes: int, retention_ms: int) -> None:
    """Have ``topics`` keep ``retention_bytes`` and ``retention_ms``, whatever the broker's
    defaults, so the `WriterGate`'s budget fits in them."""
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import (
        AdminClient,
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        ResourceType,
    )
    client = AdminClient({'bootstrap.servers': broker})
    entries = [ConfigEntry('retention.bytes', str(retention_bytes),
                           incremental_operation=AlterConfigOpType.SET),
               ConfigEntry('retention.ms', str(retention_ms),
                           incremental_operation=AlterConfigOpType.SET)]
    resources = [ConfigResource(ResourceType.TOPIC, t, incremental_configs=entries)
                 for t in topics]
    for topic, future in client.incremental_alter_configs(resources).items():
        try:
            future.result()
        except KafkaException as error:
            print(f'Could not set the retention of {topic.name}: {error}')
