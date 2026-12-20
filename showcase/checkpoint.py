"""Single-stream durable snapshot and local decision record. No order transport."""

import json
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import astuple, dataclass
from pathlib import Path

from foundation_model import EventId


class StaleWriter(RuntimeError):
    """Reload the winning checkpoint before computing more state."""


@dataclass(frozen=True)
class Snapshot:
    cursor: EventId
    state: bytes


def _key(cursor: EventId) -> str:
    return json.dumps((cursor.epoch, *astuple(cursor.topic)))


class Checkpoints:
    """Use one database per strategy and model version. Each topic/epoch is isolated."""

    def __init__(self, path: Path) -> None:
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS checkpoints (stream TEXT PRIMARY KEY, "
            "seq INTEGER NOT NULL, state BLOB NOT NULL)"
        )
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS decisions (stream TEXT, seq INTEGER, "
            "body BLOB NOT NULL, PRIMARY KEY(stream,seq))"
        )

    def close(self) -> None:
        self.db.close()

    def restore(self, anchor: Snapshot) -> Snapshot:
        row = self.db.execute(
            "SELECT seq,state FROM checkpoints WHERE stream=?", (_key(anchor.cursor),)
        ).fetchone()
        if row is None:
            if anchor.cursor.seqnum != 0:
                message = "an uninitialized stream must start at zero"
                raise StaleWriter(message)
            return anchor
        return Snapshot(
            EventId(anchor.cursor.epoch, anchor.cursor.topic, int(row[0])), bytes(row[1])
        )

    def decision_at(self, cursor: EventId) -> bytes | None:
        row = self.db.execute(
            "SELECT body FROM decisions WHERE stream=? AND seq=?", (_key(cursor), cursor.seqnum)
        ).fetchone()
        return None if row is None else bytes(row[0])

    @contextmanager
    def stage(
        self,
        prior: Snapshot,
        new: Snapshot,
        *,
        decision: bytes | None = None,
        current_head: EventId | None = None,
    ) -> Generator[None]:
        """Store a validated fold and optional decision atomically on successful exit."""
        key = _key(prior.cursor)
        if (
            key != _key(new.cursor)
            or prior.cursor.seqnum < 0
            or new.cursor.seqnum <= prior.cursor.seqnum
            or (decision is not None and current_head != new.cursor)
        ):
            message = "invalid stream, cursor or superseded decision"
            raise StaleWriter(message)
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:
            if self.restore(prior) != prior:
                message = "checkpoint advanced or state changed"
                raise StaleWriter(message)
            self.db.execute(
                "INSERT OR REPLACE INTO checkpoints VALUES(?,?,?)",
                (key, new.cursor.seqnum, new.state),
            )
            if decision is not None:
                self.db.execute(
                    "INSERT INTO decisions VALUES(?,?,?)", (key, new.cursor.seqnum, decision)
                )
            yield
