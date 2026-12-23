"""JetStream memory stream per lane, ephemeral pull reader per sequential run."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import nats
import nats.errors
from nats.js import api
from nats.js.errors import APIError

from .common import CAPACITY, HEADER, Channel, Gap, Offline

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from nats.js.client import JetStreamContext

    from .common import Endpoint


async def log_transport_error(error: Exception) -> None:
    if isinstance(error, (ConnectionRefusedError, nats.errors.UnexpectedEOF)):
        logging.debug("Test connection cut: %s", error)
    else:
        logging.warning("NATS transport: %s", error)


class JetLog(Channel):
    def __init__(self, js: JetStreamContext, name: str) -> None:
        self.js = js
        self.name = name
        self.reader: JetStreamContext.PullSubscription | None = None
        self.next_seq = 0

    async def append(self, data: bytes) -> None:
        _, seq = HEADER.unpack_from(data)
        headers = {api.Header.EXPECTED_LAST_SEQUENCE.value: str(seq - 1)}
        try:
            ack = await self.js.publish(self.name, data, headers=headers)
        except APIError as error:
            if error.err_code != 10071:  # JSStreamWrongLastSequenceErr
                raise
            reason = "expected last sequence did not match"
            raise Gap(reason) from error
        if ack.seq != seq:
            reason = f"unexpected publish ack {ack.seq}"
            raise Gap(reason)

    async def head(self) -> int:
        return (await self.js.stream_info(self.name)).state.last_seq

    async def read(self, start: int, count: int) -> list[bytes]:
        if self.reader is None or self.next_seq != start:
            if self.reader is not None:
                info = await self.reader.consumer_info()
                await self.reader.unsubscribe()
                await self.js.delete_consumer(self.name, info.name)
            config = api.ConsumerConfig(
                deliver_policy=api.DeliverPolicy.BY_START_SEQUENCE,
                opt_start_seq=start,
                ack_policy=api.AckPolicy.NONE,
                inactive_threshold=30,
            )
            self.reader = await self.js.pull_subscribe(self.name, stream=self.name, config=config)
        records = await self.reader.fetch(count, timeout=2)
        self.next_seq = start + len(records)
        return [message.data for message in records]


@asynccontextmanager
async def session(target: Endpoint, *, create: bool) -> AsyncGenerator[Channel]:
    try:
        connection = await nats.connect(
            f"nats://{target.host}:{target.port}",
            allow_reconnect=False,
            max_reconnect_attempts=1,
            reconnect_time_wait=0,
            connect_timeout=1,
            error_cb=log_transport_error,
        )
        try:
            js = connection.jetstream(timeout=2)
            if create:
                await js.add_stream(
                    name=target.name,
                    subjects=[target.name],
                    storage=api.StorageType.MEMORY,
                    max_msgs=CAPACITY,
                )
            try:
                yield JetLog(js, target.name)
            finally:
                if create:
                    await js.delete_stream(target.name)
        finally:
            await connection.close()
    except nats.errors.Error as error:
        raise Offline(str(error)) from error
