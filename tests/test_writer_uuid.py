import uuid

from mccode_plumber.file_writer_control.WriteJob import writer_uuid


def kafka_to_nexus_accepts(u: str) -> bool:
    """kafka-to-nexus' isValidUUID (src/CommandSystem/Handler.cpp, after 6.4.6)."""
    if len(u) != 36 or u[14] != '5' or u[19] != '8':
        return False
    for i, c in enumerate(u.lower()):
        if i in (8, 13, 18, 23):
            if c != '-':
                return False
        elif not (c.isdigit() or (i > 14 and c in 'abcdef')):
            return False
    return True


def test_writer_uuid_is_accepted_by_kafka_to_nexus():
    assert not kafka_to_nexus_accepts(str(uuid.uuid1()))
    for _ in range(1000):
        u = writer_uuid()
        assert kafka_to_nexus_accepts(u), u
        assert uuid.UUID(u).version == 5
