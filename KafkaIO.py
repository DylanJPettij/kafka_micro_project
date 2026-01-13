from quixstreams import Application
from typing import Optional

from enum import Enum


class ConsumerOrWriter(Enum):
    WRITER = 0
    CONSUMER = 1


class KafkaIO:
    app: Application
    consumer_or_writer: ConsumerOrWriter

    def __init__(
        self,
        broker_address: str,
        loglevel: str = "INFO",
        consumer_group: Optional[str] = None,
        auto_offset_reset: Optional[str] = None,
        consumer_or_writer: ConsumerOrWriter = ConsumerOrWriter.WRITER,
    ) -> None:

        match consumer_or_writer:
            case ConsumerOrWriter.CONSUMER:
                self.app = Application(
                    broker_address=broker_address,
                    loglevel=loglevel,
                    consumer_group=consumer_group,
                    auto_offset_reset=auto_offset_reset,
                )
            case ConsumerOrWriter.WRITER:

                self.app = Application(
                    broker_address=broker_address,
                    loglevel=loglevel,
                )
            case _:
                raise ValueError("Invalid ConsumerOrWriter value")
