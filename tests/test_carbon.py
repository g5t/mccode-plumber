import socket
import time

from mccode_plumber.carbon import CarbonListener, WriterGate, error_summary

RECEIVED = 'kafka-to-nexus.host.bifrost_detector.partition_0.received'


def send(address, text):
    host, port = address.split(':')
    with socket.create_connection((host, int(port))) as s:
        s.sendall(text.encode())


def wait_for(listener, pattern, timeout=5.0):
    end = time.monotonic() + timeout
    while not listener.matching(pattern) and time.monotonic() < end:
        time.sleep(0.01)


def test_listener_keeps_latest_and_finds_errors():
    with CarbonListener(port=0) as listener:
        send(listener.address,
             f'{RECEIVED} 3 1\n{RECEIVED} 7 2\nnot a metric\n'
             'efu.bifrost.receive.dropped 2 2\n'
             'efu.bifrost.producer.bifrost_detector.error.queue_full 1 2\n'
             'efu.bifrost.receive.packets 900 2\n'
             'efu.cbm.0.parser.readout.errors.no_data 546 2\n'
             'efu.cbm.0.parser.readout.errors.timefrac 3 2\n'
             'kafka-to-nexus.host.bifrost_detector.partition_0.bad_offsets 4 2\n')
        wait_for(listener, 'bad_offsets')
        assert listener.matching(r'\.received$') == {RECEIVED: 7.0}
        assert set(listener.errors()) == {
            'efu.bifrost.receive.dropped',
            'efu.cbm.0.parser.readout.errors.timefrac',
            'efu.bifrost.producer.bifrost_detector.error.queue_full',
            'kafka-to-nexus.host.bifrost_detector.partition_0.bad_offsets'}


def test_error_summary_counts_increases_and_restarts():
    before = {'a.receive.dropped': 5, 'b.bad_offsets': 9, 'c.write_errors': 1}
    after = {'a.receive.dropped': 8, 'b.bad_offsets': 2, 'c.write_errors': 1}
    assert error_summary(before, after) == ['a.receive.dropped +3', 'b.bad_offsets +2']


class FakeListener:
    def __init__(self):
        self.values = {RECEIVED: 99}  # a previous job's count

    def matching(self, pattern):
        import re
        return {k: v for k, v in self.values.items() if re.search(pattern, k)}

    def forget(self, pattern):
        for k in list(self.matching(pattern)):
            del self.values[k]


def test_gate_waits_for_the_writer_and_gives_up_on_a_stalled_one():
    listener, end, now = FakeListener(), {'bifrost_detector': 1000}, [0.0]

    def offsets(topics):
        return dict(end)

    def writer_reads(dt):  # the writer reads 100 messages per poll
        now[0] += dt
        listener.values[RECEIVED] = listener.values.get(RECEIVED, 0) + 100

    gate = WriterGate(listener, 'unused', ['bifrost_detector'], budget=200,
                      offsets=offsets, clock=lambda: now[0], sleep=writer_reads)
    assert RECEIVED not in listener.values  # the old job's count is forgotten
    end['bifrost_detector'] = 1500  # 500 produced, none read
    assert gate.wait()
    assert gate.unread() <= 200
    assert gate.wait(0) and gate.unread() == 0

    end['bifrost_detector'] = 3000
    gate = WriterGate(listener, 'unused', ['bifrost_detector'], budget=0, stall=5,
                      offsets=offsets, clock=lambda: now[0],
                      sleep=lambda dt: now.__setitem__(0, now[0] + dt))
    end['bifrost_detector'] = 3100
    assert not gate.wait()
