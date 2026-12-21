"""V3 LEB128/ZigZag codec. One negotiated channel per immutable topic and epoch."""

from ..core import EventId, StreamEvent, TopicKey
from .delivery import Frame

_MASK = (1 << 64) - 1
_LIMIT = 256


def _write(n: int, data: bytearray) -> None:
    if not 0 <= n <= _MASK:
        message = "field outside u64 range"
        raise ValueError(message)
    while n >= 128:
        data.append(128 | (n & 127))
        n >>= 7
    data.append(n)


def _read(data: bytes, offset: int) -> tuple[int, int]:
    n = 0
    for shift in range(0, 64, 7):
        byte = data[offset]
        offset += 1
        if shift == 63 and byte > 1:
            break
        n |= (byte & 127) << shift
        if byte < 128:
            if byte == 0 and shift:
                break
            return n, offset
    message = "noncanonical or oversized varint"
    raise ValueError(message)


def _signed(n: int) -> int:
    return ((n + (1 << 63)) & _MASK) - (1 << 63)


class DeltaBookCodec:
    """Conflate complete snapshots before encode. Reject missing baselines before mutation."""

    def __init__(self, topic: TopicKey, epoch: int, channel: int) -> None:
        self._topic = topic
        self._epoch = epoch
        self._channel = channel
        self._seq = 0
        self._ts = 0
        self._prev: tuple[int, ...] = ()

    def encode(self, frame: Frame[tuple[int, ...]], *, full: bool = False) -> bytes:
        event = frame.event
        key = event.id
        values = event.payload
        if (
            key.topic != self._topic
            or key.epoch != self._epoch
            or key.seqnum <= self._seq
            or not self._ts <= event.ts_ns < 1 << 63
            or not 1 <= len(values) <= _LIMIT
            or any(_signed(v) != v for v in values)
        ):
            message = "invalid book or cursor"
            raise ValueError(message)
        base = 0 if full or len(values) != len(self._prev) else self._seq
        data = bytearray(b"SF3")
        data.append(int(frame.valid))
        for field in (
            self._channel,
            key.epoch,
            key.seqnum,
            base,
            frame.head,
            event.ts_ns,
            len(values),
        ):
            _write(field, data)
        for i, v in enumerate(values):
            diff = _signed(v - self._prev[i]) if base else v
            _write((diff << 1) ^ (diff >> 63), data)
        self._seq, self._ts, self._prev = key.seqnum, event.ts_ns, values
        return bytes(data)

    def decode(self, data: bytes) -> Frame[tuple[int, ...]] | None:
        if len(data) < 11 or data[:3] != b"SF3" or data[3] > 1:
            return None
        offset = 4
        fields: list[int] = []
        try:
            for _ in range(7):
                val, offset = _read(data, offset)
                fields.append(val)
            channel, epoch, seq, base, head, ts, count = fields
            if (
                channel != self._channel
                or epoch != self._epoch
                or not self._seq < seq <= head < _MASK
                or not self._ts <= ts < 1 << 63
                or not 1 <= count <= _LIMIT
                or (base and (base != self._seq or len(self._prev) != count))
            ):
                return None
            values: list[int] = []
            for i in range(count):
                raw, offset = _read(data, offset)
                delta = (raw >> 1) ^ -(raw & 1)
                values.append(_signed(self._prev[i] + delta) if base else delta)
        except (IndexError, ValueError):
            return None
        if offset != len(data):
            return None
        self._seq, self._ts, self._prev = seq, ts, tuple(values)
        return Frame(
            StreamEvent(EventId(epoch, self._topic, seq), ts, self._prev), head, bool(data[3])
        )
