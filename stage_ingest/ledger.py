"""Per-show semantic ledger: dedupe, conflicts, revocations and audit.

State is keyed by ``(show_id, seq)`` so identical sequence numbers in
different shows never interfere.  Every arrival that reaches a decision leaves
an append-only *receipt*, whether it was accepted, deduplicated (an identical
resend), rejected as a conflicting version, revoked, or arrived after a revoke.
Reviewers can therefore query "by show and sequence" at any time, and revoked
subtitles leave public playback while their audit trail stays reachable.

Rules
-----
* A line is *accepted* if it is the first arrival for its key, or if its
  canonical content is identical to the earliest accepted version.  An
  identical replay is a ``dedupe`` -- recorded once in the audit, never
  duplicated in playback.
* A line whose content differs from the earliest accepted version is a
  ``conflict`` and is rejected; the first legal version remains queryable and
  visible.
* A revoke hides the key from public playback.  Repeating a revoke is a
  ``dedupe``.  A line arriving after a revoke is still ingested for the audit
  trail but stays hidden.
* A late conflict never displaces the accepted version.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

Texts = Tuple[Tuple[Optional[str], str], ...]


@dataclass(frozen=True)
class Receipt:
    """One auditable decision about a ``(show, seq)`` key."""

    show_id: str
    seq: str
    kind: str  # "line" | "revoke"
    decision: str  # "accepted" | "dedupe" | "conflict" | "revoked"
    offset: int
    content_hash: str = ""
    detail: str = ""

    def as_dict(self) -> dict:
        return {
            "show": self.show_id,
            "seq": self.seq,
            "kind": self.kind,
            "decision": self.decision,
            "offset": self.offset,
            "content_hash": self.content_hash,
            "detail": self.detail,
        }


@dataclass
class _LineState:
    content_hash: str
    texts: Texts
    offset: int
    revoked: bool = False
    revoke_offset: Optional[int] = None


@dataclass
class _KeyState:
    seq: str
    line: Optional[_LineState] = None
    receipts: List[Receipt] = field(default_factory=list)
    revoked_early: bool = False

    @property
    def visible(self) -> bool:
        return self.line is not None and not self.line.revoked and not self.revoked_early


class ShowLedger:
    def __init__(self, show_id: str) -> None:
        self.show_id = show_id
        self.keys: Dict[str, _KeyState] = {}
        self.order: List[str] = []  # accepted sequence order
        self.ended = False

    def key(self, seq: str) -> _KeyState:
        k = self.keys.get(seq)
        if k is None:
            k = _KeyState(seq=seq)
            self.keys[seq] = k
        return k

    def visible_sequence(self) -> List[str]:
        return [s for s in self.order if self.keys[s].visible]


class Ledger:
    """Multi-show ledger with a canonical, deterministic event stream."""

    def __init__(self) -> None:
        self.shows: Dict[str, ShowLedger] = {}
        self.events: List[Receipt] = []

    def show(self, show_id: str) -> ShowLedger:
        sh = self.shows.get(show_id)
        if sh is None:
            sh = ShowLedger(show_id)
            self.shows[show_id] = sh
        return sh

    # ------------------------------------------------------------------ apply
    def apply_line(
        self,
        show_id: str,
        seq: str,
        offset: int,
        content_hash: str,
        texts: Texts,
    ) -> Receipt:
        sh = self.show(show_id)
        k = sh.key(seq)
        if k.line is None:
            k.line = _LineState(content_hash=content_hash, texts=texts, offset=offset)
            sh.order.append(seq)
            receipt = Receipt(
                show_id, seq, "line", "accepted", offset, content_hash,
                "first accepted version" if not k.revoked_early else "accepted after revoke",
            )
        elif k.line.content_hash == content_hash:
            receipt = Receipt(
                show_id, seq, "line", "dedupe", offset, content_hash,
                f"identical to accepted line at byte {k.line.offset}",
            )
        else:
            receipt = Receipt(
                show_id, seq, "line", "conflict", offset, content_hash,
                f"differs from accepted line at byte {k.line.offset}",
            )
        k.receipts.append(receipt)
        self.events.append(receipt)
        return receipt

    def apply_revoke(self, show_id: str, seq: str, offset: int) -> Receipt:
        sh = self.show(show_id)
        k = sh.key(seq)
        if k.line is None:
            k.revoked_early = True
            receipt = Receipt(
                show_id, seq, "revoke", "accepted", offset, "",
                "before line",
            )
        elif k.line.revoked:
            receipt = Receipt(
                show_id, seq, "revoke", "dedupe", offset, "",
                f"line already revoked at byte {k.line.revoke_offset}",
            )
        else:
            k.line.revoked = True
            k.line.revoke_offset = offset
            receipt = Receipt(
                show_id, seq, "revoke", "accepted", offset, "",
                "line hidden from playback",
            )
        k.receipts.append(receipt)
        self.events.append(receipt)
        return receipt

    # ----------------------------------------------------------------- queries
    def receipts(self, show_id: str, seq: Optional[str] = None) -> List[Receipt]:
        sh = self.shows.get(show_id)
        if sh is None:
            return []
        if seq is not None:
            k = sh.keys.get(seq)
            return list(k.receipts) if k else []
        out: List[Receipt] = []
        for k in sh.keys.values():
            out.extend(k.receipts)
        return out

    def visible_playlist(self, show_id: str) -> List[Tuple[str, Texts]]:
        sh = self.shows.get(show_id)
        if sh is None:
            return []
        out = []
        for seq in sh.visible_sequence():
            line = sh.keys[seq].line
            assert line is not None
            out.append((seq, line.texts))
        return out

    def review(self, show_id: str, seq: str) -> dict:
        """Full audit view for a reviewer: status plus every receipt."""

        sh = self.shows.get(show_id)
        k = sh.keys.get(seq) if sh else None
        if k is None:
            return {"show": show_id, "seq": seq, "status": "unknown", "receipts": []}
        if k.revoked_early and k.line is None:
            status = "revoked-only"
        elif k.line is None:
            status = "unknown"
        elif k.line.revoked:
            status = "revoked"
        else:
            status = "visible"
        return {
            "show": show_id,
            "seq": seq,
            "status": status,
            "texts": None if k.line is None else k.line.texts,
            "receipts": [r.as_dict() for r in k.receipts],
        }

    # -------------------------------------------------------- serialisation
    def dump(self) -> dict:
        shows = {}
        for show_id, sh in self.shows.items():
            keys = {}
            for seq, k in sh.keys.items():
                keys[seq] = {
                    "line": None
                    if k.line is None
                    else {
                        "content_hash": k.line.content_hash,
                        "texts": [[l, t] for l, t in k.line.texts],
                        "offset": k.line.offset,
                        "revoked": k.line.revoked,
                        "revoke_offset": k.line.revoke_offset,
                    },
                    "receipts": [r.as_dict() for r in k.receipts],
                    "revoked_early": k.revoked_early,
                }
            shows[show_id] = {
                "order": list(sh.order),
                "ended": sh.ended,
                "keys": keys,
            }
        return {
            "shows": shows,
            "events": [r.as_dict() for r in self.events],
        }

    @classmethod
    def load(cls, data: dict) -> "Ledger":
        led = cls()
        for show_id, sd in data.get("shows", {}).items():
            sh = led.show(show_id)
            sh.order = list(sd.get("order", []))
            sh.ended = sd.get("ended", False)
            for seq, kd in sd.get("keys", {}).items():
                k = sh.key(seq)
                line = kd.get("line")
                if line is not None:
                    k.line = _LineState(
                        content_hash=line["content_hash"],
                        texts=tuple((l, t) for l, t in line["texts"]),
                        offset=line["offset"],
                        revoked=line.get("revoked", False),
                        revoke_offset=line.get("revoke_offset"),
                    )
                k.revoked_early = kd.get("revoked_early", False)
                k.receipts = [_receipt_from_dict(r) for r in kd.get("receipts", [])]
        led.events = [_receipt_from_dict(r) for r in data.get("events", [])]
        return led


def _receipt_from_dict(d: dict) -> Receipt:
    return Receipt(
        show_id=d["show"],
        seq=d["seq"],
        kind=d["kind"],
        decision=d["decision"],
        offset=d["offset"],
        content_hash=d.get("content_hash", ""),
        detail=d.get("detail", ""),
    )
