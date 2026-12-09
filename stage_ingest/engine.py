"""Incremental, resumable consumer glue.

The :class:`Engine` combines the byte-level
:class:`~stage_ingest.framing.FramedStream` with the semantic
:class:`~stage_ingest.ledger.Ledger`:

* accept a block of bytes plus the *show identity* and the block's absolute
  start offset in the show's original byte stream (first byte = 0),
* commit every complete record to the ledger immediately, in wire order,
* expose the first record that is *not yet completely received* together with
  its start offset (per show, for the interruption report),
* checkpoint / reconnect: on a disconnect the engine retains a replay tail
  starting at the last complete record.  Reconnection creates a fresh scanner
  over that tail plus the resumed bytes, so the replayed last complete record
  is deduplicated by offset and the incomplete record is rebuilt from scratch.
  The final state then matches the uninterrupted stream exactly.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .framing import FrameError, FramedStream, Record, TextPiece
from .ledger import Ledger, Receipt, Texts


def canonical_texts(texts: Tuple[TextPiece, ...]) -> Tuple[str, Texts]:
    """Return ``(stable content hash, (lang, text) pairs)`` for a line."""

    pairs: Texts = tuple((piece.lang, piece.text) for piece in texts)
    payload = json.dumps(
        [[lang, text] for lang, text in pairs],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha1(payload.encode("utf-8")).hexdigest(), pairs


@dataclass
class FeedOutcome:
    """What became visible / auditable as a direct result of one feed."""

    records: List[Record] = field(default_factory=list)
    receipts: List[Receipt] = field(default_factory=list)
    header_show: Optional[str] = None
    document_ended: bool = False
    incomplete_show: Optional[str] = None
    incomplete_offset: Optional[int] = None
    first_visible_ns: Optional[int] = None
    last_visible_ns: Optional[int] = None
    first_latency_ns: Optional[int] = None
    committed: bool = False


@dataclass(frozen=True)
class ResumePoint:
    """Durable resume information for an interrupted show."""

    show_id: str
    next_byte: int
    last_record_offset: Optional[int]
    replay_from: int


@dataclass
class ShowState:
    show_id: str
    stream: FramedStream = field(default_factory=FramedStream)
    next_byte: int = 0
    last_record_offset: Optional[int] = None
    first_visible_ns: Optional[int] = None
    seen_offsets: set = field(default_factory=set)
    events: List[Receipt] = field(default_factory=list)
    complete: bool = False
    header_seen: bool = False
    # Raw bytes from ``tail_origin`` through ``next_byte``; retained so a
    # reconnect can replay the last complete record and the incomplete one.
    tail: bytearray = field(default_factory=bytearray)
    tail_origin: Optional[int] = None

    def resume_point(self) -> ResumePoint:
        replay_from = (
            self.last_record_offset if self.last_record_offset is not None else 0
        )
        return ResumePoint(
            show_id=self.show_id,
            next_byte=self.next_byte,
            last_record_offset=self.last_record_offset,
            replay_from=replay_from,
        )


class Engine:
    """Multi-show incremental consumer with checkpoint/resume support."""

    def __init__(self, ledger: Optional[Ledger] = None) -> None:
        self.ledger = ledger or Ledger()
        self.shows: Dict[str, ShowState] = {}
        self.event_ns: List[int] = []

    def show(self, show_id: str) -> ShowState:
        st = self.shows.get(show_id)
        if st is None:
            st = ShowState(show_id=show_id)
            self.shows[show_id] = st
        return st

    # --------------------------------------------------------------------- feed
    def feed(
        self,
        show_id: str,
        origin: int,
        data: bytes,
        *,
        now_ns: Optional[int] = None,
    ) -> FeedOutcome:
        """Feed one block for ``show_id`` starting at absolute ``origin``."""

        arrival = time.perf_counter_ns() if now_ns is None else now_ns
        st = self.show(show_id)
        if origin < 0:
            raise FrameError("origin must be non-negative")
        if not data:
            # Empty blocks are no-ops (the producer may insert any number).
            outcome = FeedOutcome(header_show=st.stream.show_id)
            if st.stream.incomplete_offset is not None and not st.complete:
                outcome.incomplete_show = show_id
                outcome.incomplete_offset = st.stream.incomplete_offset
            return outcome
        if origin < st.next_byte:
            raise FrameError(
                f"origin {origin} precedes the next byte {st.next_byte} "
                f"for show {show_id!r}"
            )
        if origin > st.next_byte:
            raise FrameError(
                f"gap for show {show_id!r}: expected byte {st.next_byte}, got {origin}"
            )

        # Retain replay bytes from the last complete record onward.
        if st.tail_origin is None:
            st.tail_origin = origin
            st.tail = bytearray()
        tail_end = st.tail_origin + len(st.tail)
        if origin >= tail_end:
            if origin > tail_end:
                # The retained tail does not reach here; keep only what this
                # feed contributes (resume replays from the last record).
                st.tail_origin = origin
                st.tail = bytearray()
            st.tail.extend(data)
        else:
            # Overlap with the retained tail (a replay): replace the
            # overlapping suffix.
            keep = origin - st.tail_origin
            del st.tail[keep:]
            st.tail.extend(data)

        result = st.stream.feed(origin, data)
        if st.stream.show_id is not None:
            st.header_seen = True
        st.next_byte = origin + len(data)

        outcome = FeedOutcome(
            header_show=st.stream.show_id,
            document_ended=result.document_ended,
        )
        if result.records:
            for record in result.records:
                if record.offset in st.seen_offsets:
                    # Replayed complete record (reconnect): no second event.
                    continue
                st.seen_offsets.add(record.offset)
                receipt = self._apply_record(st, record)
                st.events.append(receipt)
                self.event_ns.append(arrival)
                outcome.records.append(record)
                outcome.receipts.append(receipt)
                st.last_record_offset = record.offset
            now = time.perf_counter_ns()
            outcome.first_visible_ns = now
            outcome.last_visible_ns = now
            outcome.committed = True
            if st.first_visible_ns is None:
                st.first_visible_ns = now
                outcome.first_latency_ns = now - arrival
            # Discard replay bytes before the last complete record.
            self._trim_tail(st)
        if result.document_ended:
            st.complete = True
            self.ledger.show(show_id).ended = True
        if result.incomplete_offset is not None and not result.document_ended:
            outcome.incomplete_show = show_id
            outcome.incomplete_offset = result.incomplete_offset
        return outcome

    def _trim_tail(self, st: ShowState) -> None:
        if st.last_record_offset is None or st.tail_origin is None:
            return
        drop = st.last_record_offset - st.tail_origin
        if drop > 0:
            del st.tail[:drop]
            st.tail_origin = st.last_record_offset

    def _apply_record(self, st: ShowState, record: Record) -> Receipt:
        if record.kind == "line":
            content_hash, pairs = canonical_texts(record.texts)
            return self.ledger.apply_line(
                st.show_id, record.seq, record.offset, content_hash, pairs
            )
        return self.ledger.apply_revoke(st.show_id, record.seq, record.offset)

    # --------------------------------------------------------------- reporting
    def interruption_report(self) -> Optional[Tuple[str, int]]:
        """``(first show, offset)`` whose first record is still incomplete."""

        for show_id, st in self.shows.items():
            if st.complete:
                continue
            off = st.stream.incomplete_offset
            if off is not None:
                return show_id, off
        return None

    def resume_point(self, show_id: str) -> ResumePoint:
        return self.show(show_id).resume_point()

    # -------------------------------------------------------------- checkpoint
    def checkpoint(self) -> dict:
        shows = {}
        for show_id, st in self.shows.items():
            replay_from = st.last_record_offset if st.last_record_offset is not None else 0
            shows[show_id] = {
                "next_byte": st.next_byte,
                "last_record_offset": st.last_record_offset,
                "complete": st.complete,
                "header_seen": st.header_seen,
                "show_id": st.stream.show_id,
                "replay_from": replay_from,
                "tail_origin": st.tail_origin,
                "tail": bytes(st.tail).hex(),
                "seen_offsets": sorted(st.seen_offsets),
            }
        return {"shows": shows, "ledger": self.ledger.dump()}

    def resume(self, checkpoint: dict) -> None:
        """Restore from a checkpoint and prepare for a replay connection.

        A show is re-parsed from absolute byte 0 using the retained replay tail
        (from the last complete record through the last received byte) as a
        prefix.  Re-parsing the last complete record is harmless -- records
        are deduplicated by offset -- and the incomplete record is rebuilt
        from scratch.  The producer continues at :meth:`replay_position`, the
        next byte the engine needs.
        """

        self.ledger = Ledger.load(checkpoint["ledger"])
        for show_id, data in checkpoint.get("shows", {}).items():
            st = self.show(show_id)
            st.complete = data.get("complete", False)
            st.header_seen = data.get("header_seen", False)
            st.seen_offsets = set(data.get("seen_offsets", []))
            st.last_record_offset = data.get("last_record_offset")
            origin = data.get("replay_from")
            if origin is None:
                origin = 0
            stored_tail = bytes.fromhex(data.get("tail", ""))
            tail_origin = data.get("tail_origin")
            if tail_origin is None:
                tail_origin = origin
            if origin > tail_origin:
                skip = origin - tail_origin
                if skip <= len(stored_tail):
                    stored_tail = stored_tail[skip:]
                else:
                    stored_tail = b""
                tail_origin = origin
            fr = FramedStream()
            if origin == 0:
                fr.state = "prologue"
            else:
                fr.state = "body"
                fr.show_id = data.get("show_id") or show_id
                fr.show_origin = 0
            fr.buffer_origin = origin
            fr.buffer = bytearray(stored_tail)
            fr.p = 0
            fr._next_origin = origin
            st.stream = fr
            st.tail_origin = origin
            st.tail = bytearray(stored_tail)
            st.next_byte = origin

    def replay_position(self, show_id: str) -> int:
        """Absolute offset at which the reconnecting producer should resume."""

        return self.show(show_id).resume_point().replay_from


def load_json(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def save_json(path: str, payload: dict) -> None:
    import os
    import tempfile

    directory = os.path.dirname(os.path.abspath(path)) or "."
    fd, tmp = tempfile.mkstemp(dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, sort_keys=True)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
