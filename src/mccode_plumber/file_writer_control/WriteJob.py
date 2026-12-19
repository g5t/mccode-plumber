from __future__ import annotations

import uuid
from datetime import datetime, timedelta

from streaming_data_types import serialise_pl72



def writer_uuid() -> str:
    """A random id the file-writer accepts for a job or a command.

    kafka-to-nexus after 6.4.6 accepts only ids shaped like NICOS's: version 5,
    variant 8, and only decimal digits in the first 13 characters; it rejects the
    uuid1 ids this module used to make.
    """
    h = uuid.uuid4().hex
    d = "".join(str(int(c, 16) % 10) for c in h[:12])
    return f"{d[:8]}-{d[8:]}-5{h[13:16]}-8{h[17:20]}-{h[20:]}"

class WriteJob:
    """
    Represents a file-writer write job (before it has been started).
    """

    def __init__(
        self,
        nexus_structure: str,
        file_name: str,
        broker: str,
        start_time: datetime,
        stop_time: datetime | None = None,
        job_id="",
        instrument_name: str = "",
        run_name: str = "",
        metadata: str = "",
        control_topic: str = "",
    ):
        self.structure = nexus_structure
        self.file = file_name
        if job_id:
            try:
                uuid.UUID(job_id)
                self.job_id = job_id
            except ValueError as e:
                raise RuntimeError("Job ID should be a valid UUID.") from e
        else:
            self.job_id = writer_uuid()
        self.start = start_time
        self.stop = stop_time or self.start + timedelta(days=365.25 * 10)
        self._service_id = ""
        self.broker = broker
        self.instrument_name = instrument_name
        self.run_name = run_name
        self.metadata = metadata
        self.control_topic = control_topic

    def generate_new_job_id(self):
        """
        Generate a new job id. Should be called if an attempt at starting this write job fails and another attempt is made.
        """
        self.job_id = writer_uuid()

    @property
    def service_id(self) -> str:
        """
        The service identifier that should process this job. Defaults to an empty string.
        .. note:: Must be set if job is to be processed by a specific file-writer instance.
        """
        return self._service_id

    @service_id.setter
    def service_id(self, new_service_id: str):
        self._service_id = new_service_id

    def get_start_message(self) -> bytes:
        """
        Generate the (flatbuffer) start message that will start this job. If you are sending the message to a specific
        file-writer instance, you have to set the service_id property first or the message will fail to start the job.
        :return: A flatbuffer message that holds the necessary information for starting a write job.
        """
        return serialise_pl72(
            self.job_id,
            self.file,
            self.start,
            self.stop,
            nexus_structure=self.structure,
            service_id=self.service_id,
            broker=self.broker,
            instrument_name=self.instrument_name,
            run_name=self.run_name,
            metadata=self.metadata,
            control_topic=self.control_topic,
        )
