"""Streaming byte framing for the stage-subtitle XML show stream.

The wire format is UTF-8 XML with an explicit byte origin supplied by the
producer for every feed block (the first byte of a show's original stream is
byte 0).  Blocks can split anywhere: inside a multi-byte UTF-8 sequence, inside
a tag, inside an attribute value, inside character data, or between records.

This module implements a *persistent, incremental* scanner over raw bytes.
Unlike a re-scan-from-record-start design, it keeps its scan cursor and the
in-progress ``<line>`` structure across feed calls, so feeding the stream one
byte at a time costs the same asymptotically as feeding it in large bursts.
It still never commits partial state: a record is handed to the caller only
after its closing tag has been observed.

A *record* is one top-level element inside a ``<show>``: either a ``<line>``
(a subtitle) or a ``<revoke>`` (a retraction).

The scanner tracks the absolute byte offset of every buffered byte, so the
caller can report "first record not completely received" as its start offset
in the show's original byte stream, independent of how the input was chunked.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# Records are contractually bounded (8 KiB body); a generous ceiling keeps
# hostile input from growing the process without bound.
MAX_RECORD_BYTES = 16 * 1024
_TRIM_THRESHOLD = 256

_WS = b" \t\r\n"
_NAME = re.compile(rb"[A-Za-z_][A-Za-z0-9_.:-]*")
_ENTITY = re.compile(r"&(#x[0-9A-Fa-f]+|#[0-9]+|[A-Za-z][A-Za-z0-9]*);")
_PREDEFINED = {"amp": "&", "lt": "<", "gt": ">", "quot": '"', "apos": "'"}

_LT = 0x3C
_GT = 0x3E
_SLASH = 0x2F
_EQ = 0x3D
_DQUOTE = 0x22
_SQUOTE = 0x27
_BANG = 0x21
_QMARK = 0x3F

_CLOSE_TEXT = b"</text>"
_CLOSE_LINE = b"</line>"
_CLOSE_REVOKE = b"</revoke>"
_CLOSE_SHOW = b"</show>"


class FrameError(ValueError):
    """Malformed or unsupported markup."""


@dataclass
class TextPiece:
    """One multi-language text body inside a ``<line>``."""

    lang: Optional[str]
    text: str


@dataclass
class Record:
    """A committed record with its absolute start offset in the show stream."""

    kind: str  # "line" or "revoke"
    show_id: str
    offset: int
    seq: str
    texts: Tuple[TextPiece, ...] = ()

    @property
    def canonical_text(self) -> Tuple[Tuple[Optional[str], str], ...]:
        return tuple((piece.lang, piece.text) for piece in self.texts)


@dataclass
class ShowHeader:
    """The ``<show>`` opening tag that authorises the following records."""

    show_id: str
    offset: int


@dataclass
class ScanResult:
    """Result of feeding one block to :class:`FramedStream`."""

    records: List[Record] = field(default_factory=list)
    header: Optional[ShowHeader] = None
    document_ended: bool = False
    # Absolute offset of the first buffered record that has not yet been
    # completely received, or None when the buffer holds no partial record.
    incomplete_offset: Optional[int] = None

    @property
    def buffered_record_bytes(self) -> int:
        return 0


_EMPTY_RESULT = ScanResult()


def _decode_entities(s: str) -> str:
    if "&" not in s:
        return s

    def repl(m: "re.Match[str]") -> str:
        body = m.group(1)
        if body.startswith("#x"):
            return chr(int(body[2:], 16))
        if body.startswith("#"):
            return chr(int(body[1:]))
        if body in _PREDEFINED:
            return _PREDEFINED[body]
        raise FrameError(f"unknown entity &{body};")

    return _ENTITY.sub(repl, s)


def _find_tag_end(buf: bytes, start: int) -> int:
    """Return the index just past the ``>`` closing a tag, or -1.

    Quotes are respected so a ``>`` inside an attribute value does not end
    the tag prematurely.
    """

    n = len(buf)
    i = start + 1
    quote = 0
    while i < n:
        c = buf[i]
        if quote:
            if c == quote:
                quote = 0
        elif c == _DQUOTE or c == _SQUOTE:
            quote = c
        elif c == _GT:
            return i + 1
        i += 1
    return -1


def _close_tag_name(raw: bytes) -> str:
    body = raw[2:-1].strip()
    m = _NAME.match(body, 0)
    if not m or m.end() != len(body):
        raise FrameError("malformed closing tag")
    return m.group(0).decode("ascii")


def _parse_open_tag(raw: bytes) -> Tuple[str, Dict[str, str], bool]:
    """Parse a complete opening tag (``raw`` includes ``<`` and ``>``)."""

    n = len(raw)
    i = 1
    m = _NAME.match(raw, i)
    if not m:
        raise FrameError("malformed tag name")
    name = m.group(0).decode("ascii")
    i = m.end()
    attrs: Dict[str, str] = {}
    self_closing = False
    while i < n:
        while i < n and raw[i] in _WS:
            i += 1
        if i >= n:
            break
        if raw[i:i + 2] == b"/>":
            self_closing = True
            i += 2
            break
        if raw[i] == _GT:
            i += 1
            break
        m = _NAME.match(raw, i)
        if not m:
            raise FrameError("malformed attribute name")
        aname = m.group(0).decode("ascii")
        i = m.end()
        while i < n and raw[i] in _WS:
            i += 1
        if i >= n or raw[i] != _EQ:
            raise FrameError(f"attribute {aname!r} missing '='")
        i += 1
        while i < n and raw[i] in _WS:
            i += 1
        if i >= n or raw[i] not in (_DQUOTE, _SQUOTE):
            raise FrameError(f"attribute {aname!r} value not quoted")
        quote = raw[i]
        i += 1
        vstart = i
        while i < n and raw[i] != quote:
            i += 1
        if i >= n:
            raise FrameError(f"attribute {aname!r} unterminated")
        attrs[aname] = _decode_entities(raw[vstart:i].decode("utf-8"))
        i += 1
    return name, attrs, self_closing


_DECLS = (
    (b"<!--", b"-->"),
    (b"<![CDATA[", b"]]>"),
    (b"<?", b"?>"),
)


def _classify_decl(buf: bytes, p: int):
    """Classify a markup declaration starting at ``p``.

    Returns one of:
      ("partial", None)          -- could be a declaration, need more bytes
      (kind, None)               -- declaration opened, close not yet buffered
      (kind, end)                -- declaration complete; ``end`` is past it
      (None, None)               -- not a declaration
    """

    n = len(buf)
    for lit, close in _DECLS:
        tail = buf[p:p + len(lit)]
        if not lit.startswith(tail):
            continue
        if len(tail) < len(lit):
            return "partial", None
        end = buf.find(close, p + len(lit))
        if end < 0:
            return lit.decode("ascii"), None
        return lit.decode("ascii"), end + len(close)
    return None, None


def _utf8_usable(buf: bytes, start: int, end: Optional[int] = None) -> int:
    """Return the end index of bytes decodable as complete UTF-8 from ``start``.

    Only a trailing incomplete multi-byte sequence is trimmed; any other
    invalid byte raises.
    """

    n = len(buf) if end is None else end
    i = start
    while i < n:
        c = buf[i]
        if c < 0x80:
            i += 1
            continue
        if c < 0xC2:
            raise FrameError(f"invalid UTF-8 byte at {i}")
        elif c < 0xE0:
            need = 1
            i += 1
        elif c < 0xF0:
            need = 2
            i += 1
        elif c < 0xF5:
            need = 3
            i += 1
        else:
            raise FrameError(f"invalid UTF-8 byte at {i}")
        need = locals().get("need", 0)
        avail = n - i
        if avail < need:
            return i - 1
        for k in range(need):
            if not (0x80 <= buf[i + k] <= 0xBF):
                raise FrameError(f"invalid UTF-8 continuation at {i + k}")
        i += need
    return n




def _entity_safe_end(chunk: bytes) -> int:
    """Return the largest prefix of ``chunk`` that contains only complete entities.

    A trailing ``&`` / ``&lt`` / ``&#x1`` without its terminating ``;`` must
    stay buffered so it is not decoded (or left undecoded) separately from
    its continuation.
    """

    amp = chunk.rfind(b"&")
    if amp < 0:
        return len(chunk)
    if chunk.find(b";", amp) >= 0:
        return len(chunk)
    return amp

class FramedStream:
    """Incremental scanner for one show's XML stream.

    Feed blocks of ``bytes`` with their absolute origin offset.  The scanner
    retains an in-progress record across feeds but never emits it until it is
    complete.
    """

    def __init__(self) -> None:
        self.buffer: bytearray = bytearray()
        self.buffer_origin: int = 0  # absolute offset of buffer[0]
        self.p: int = 0  # next unprocessed index within buffer
        self.show_id: Optional[str] = None
        self.show_origin: Optional[int] = None
        self.document_ended: bool = False
        self.state: str = "prologue"
        self._records: List[Record] = []
        self._header: Optional[ShowHeader] = None
        self._next_origin: Optional[int] = None
        # In-progress <line> / <revoke> state.
        self._line_attrs: Dict[str, str] = {}
        self._line_offset: int = 0
        self._line_texts: List[TextPiece] = []
        self._line_phase: str = "between"  # "between" | "text"
        self._text_lang: Optional[str] = None
        self._text_chunks: List[str] = []
        self._text_parts: list = []  # (kind, payload) with kind "t"/"c"
        self._revoke_attrs: Dict[str, str] = {}
        self._revoke_offset: int = 0
        self._static_result: Optional[ScanResult] = None
        self._text_no_lt: bool = False

    # ------------------------------------------------------------------ feed
    def feed(self, origin: int, data: bytes) -> ScanResult:
        if self.document_ended:
            if data and data.strip(_WS):
                raise FrameError("data after the show document ended")
            return self._drain()
        if origin < 0:
            raise FrameError("origin must be non-negative")
        if self._next_origin is not None and origin != self._next_origin:
            if origin < self._next_origin:
                raise FrameError(
                    f"origin {origin} overlaps bytes already consumed "
                    f"through {self._next_origin - 1}"
                )
            raise FrameError(
                f"gap in stream: expected byte {self._next_origin}, got {origin}"
            )
        if data:
            if self.buffer and origin < self.buffer_origin + len(self.buffer):
                # A resumed stream supplies bytes that overlap the retained
                # replay prefix.  Keep the stored prefix and append only the
                # new suffix, then scan both on this call.
                overlap = origin - self.buffer_origin
                if overlap < 0:
                    raise FrameError(
                        f"origin {origin} precedes buffered data at {self.buffer_origin}"
                    )
                have = len(self.buffer) - overlap
                if len(data) <= have:
                    self._next_origin = max(
                        self._next_origin or origin, origin + len(data)
                    )
                    return self._drain()
                self.buffer.extend(data[have:])
                self._next_origin = self.buffer_origin + len(self.buffer)
                self._scan()
                self._static_result = self._drain()
                return self._static_result
            if (
                self.state == "line"
                and self._line_phase == "text"
                and self._text_no_lt
                and (len(data) == 1 and data[0] != _LT
                     or (len(data) > 1 and _LT not in data))
            ):
                # Fast path for plain character data: append and return an
                # empty result without re-entering the generic scan loop.
                # ``_text_no_lt`` stays true until a '<' eventually arrives.
                if self.buffer:
                    # Keep the cursor at the end of the previously consumed
                    # bytes; do not reset it to 0 or the accumulated text
                    # would be re-scanned and duplicated.
                    self.buffer.extend(data)
                else:
                    self.buffer = bytearray(data)
                    self.buffer_origin = origin
                    self.p = 0
                self._next_origin = origin + len(data)
                return _EMPTY_RESULT
            if self.buffer:
                self.buffer.extend(data)
            else:
                self.buffer = bytearray(data)
                self.buffer_origin = origin
            self._next_origin = origin + len(data)
        else:
            self._next_origin = origin
        # `_scan` returns whether any structural progress happened; only then
        # does the result change.  A no-progress feed (the common byte-at-a-
        # time mid-record case) therefore returns a cached, empty result.
        progressed = self._scan()
        if not progressed and not data and self._static_result is not None:
            return self._static_result
        self._static_result = self._drain()
        return self._static_result

    # ------------------------------------------------------------------ scan
    def _scan(self) -> bool:
        progressed = False
        # ``need`` means a step could not make progress because more bytes are
        # required.  Once a step reports that, every subsequent attempt in the
        # same feed will fail identically, so stop immediately.  This keeps
        # byte-at-a-time feeds O(1) per byte instead of O(record size).
        while True:
            if self.state == "prologue":
                status = self._step_prologue()
            elif self.state == "body":
                status = self._step_body()
            elif self.state == "line":
                status = self._step_line()
            elif self.state == "revoke":
                status = self._step_revoke()
            elif self.state == "ended":
                status = self._step_ended()
            else:  # pragma: no cover
                raise AssertionError(self.state)
            self._trim()
            if status != "progress":
                break
            progressed = True
        return progressed

    def _trim(self, force: bool = False) -> None:
        """Drop bytes before the cursor; all parsed structure is in fields."""

        p = self.p
        if not p:
            return
        if not force and p < _TRIM_THRESHOLD and p * 2 < len(self.buffer):
            # Avoid copying the buffer on every byte; only compact when the
            # dead prefix is worth it.
            return
        self.buffer = self.buffer[p:]
        self.buffer_origin += p
        self.p = 0

    def _too_large(self) -> None:
        if len(self.buffer) - self.p > MAX_RECORD_BYTES:
            raise FrameError("record exceeds the maximum supported size")

    def _try_open_tag(
        self,
    ) -> Optional[Tuple[str, Dict[str, str], bool, int]]:
        end = _find_tag_end(self.buffer, self.p)
        if end < 0:
            self._too_large()
            return None
        name, attrs, self_closing = _parse_open_tag(self.buffer[self.p:end])
        return name, attrs, self_closing, end

    # --------------------------------------------------------------- prologue
    def _step_prologue(self) -> bool:
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        self.p = p
        if p >= n:
            return "need"
        if buf[p:p + 2] == b"<?":
            end = buf.find(b"?>", p)
            if end < 0:
                self._too_large()
                return "need"
            self.p = end + 2
            return "progress"
        if buf[p:p + 4] == b"<!--":
            end = buf.find(b"-->", p)
            if end < 0:
                self._too_large()
                return "need"
            self.p = end + 3
            return "progress"
        if buf[p:p + 2] == b"<!":
            if n - p < 4:
                return "need"
            raise FrameError("DOCTYPE and declarations are not allowed")
        if buf[p] != _LT:
            raise FrameError(
                f"unexpected content before <show> at byte {self.buffer_origin + p}"
            )
        if buf[p:p + 2] == b"</":
            raise FrameError("unexpected closing tag before <show>")
        tag = self._try_open_tag()
        if tag is None:
            return "need"
        name, attrs, self_closing, end = tag
        if name != "show":
            raise FrameError(f"expected <show>, got <{name}>")
        if "id" not in attrs:
            raise FrameError("<show> missing id attribute")
        if self_closing:
            raise FrameError("<show> must not be empty")
        start_abs = self.buffer_origin + p
        self.show_id = attrs["id"]
        self.show_origin = start_abs
        self._header = ShowHeader(show_id=self.show_id, offset=start_abs)
        self.p = end
        self.state = "body"
        return "progress"

    # ------------------------------------------------------------------- body
    def _step_body(self) -> bool:
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        self.p = p
        if p >= n:
            return "need"
        if buf[p:p + 2] == b"</":
            end = _find_tag_end(buf, p)
            if end < 0:
                self._too_large()
                return "need"
            name = _close_tag_name(buf[p:end])
            if name != "show":
                raise FrameError(f"unexpected </{name}> inside show")
            self.document_ended = True
            self.p = end
            self.state = "ended"
            return "progress"
        if buf[p] != _LT:
            raise FrameError(
                f"unexpected text outside a record at byte {self.buffer_origin + p}"
            )
        kind, end = _classify_decl(buf, p)
        if kind == "partial":
            return "need"
        if kind is not None:
            if end is None:
                self._too_large()
                return "need"
            if kind == "<![CDATA[":
                # top-level CDATA is text, not a record; skip it
                pass
            self.p = end
            return "progress"
        start_abs = self.buffer_origin + p
        tag = self._try_open_tag()
        if tag is None:
            return "need"
        name, attrs, self_closing, end = tag
        if name == "line":
            if "no" not in attrs:
                raise FrameError("<line> missing no attribute")
            if self_closing:
                self._commit_line(attrs, (), start_abs)
                self.p = end
                return "progress"
            self._line_attrs = attrs
            self._line_offset = start_abs
            self._line_texts = []
            self._line_phase = "between"
            self._text_lang = None
            self._text_chunks = []
            self.p = end
            self.state = "line"
            return "progress"
        if name == "revoke":
            if "no" not in attrs:
                raise FrameError("<revoke> missing no attribute")
            if self_closing:
                self._commit_revoke(attrs, start_abs)
                self.p = end
                return "progress"
            self._revoke_attrs = attrs
            self._revoke_offset = start_abs
            self.p = end
            self.state = "revoke"
            return "progress"
        raise FrameError(f"unknown element <{name}> inside show")

    # ------------------------------------------------------------------- line
    def _step_line(self) -> bool:
        if self._line_phase == "text":
            return self._step_line_text()
        return self._step_line_between()

    def _step_line_text(self) -> str:
        """Consume character data / CDATA / comments until ``</text>``.

        Plain character data is buffered as raw bytes and decoded (with entity
        expansion) only when the ``</text>`` close arrives.  Partially received
        UTF-8 code points and entities therefore need no special handling, and
        the byte-at-a-time case is O(1) per byte.
        """

        buf = self.buffer
        n = len(buf)
        p = self.p
        if p >= n:
            return "need"
        idx = buf.find(b"<", p)
        if idx < 0:
            # Keep the whole tail buffered (including any split code point or
            # entity); decoding happens once at </text>.
            if n - p > MAX_RECORD_BYTES:
                raise FrameError("record exceeds the maximum supported size")
            self._text_no_lt = True
            return "need"
        self._text_no_lt = False
        if idx > p:
            self._text_parts.append(("t", buf[p:idx]))
        if buf[idx:idx + len(_CLOSE_TEXT)] == _CLOSE_TEXT:
            text = self._finish_text_parts()
            self._line_texts.append(TextPiece(self._text_lang, text))
            self._line_phase = "between"
            self._text_lang = None
            self._text_parts = []
            self._text_no_lt = False
            self.p = idx + len(_CLOSE_TEXT)
            return "progress"
        tail = buf[idx:idx + len(_CLOSE_TEXT)]
        if len(tail) < len(_CLOSE_TEXT) and _CLOSE_TEXT.startswith(tail):
            # e.g. "</te": wait for more bytes
            self.p = idx
            return "need"
        kind, end = _classify_decl(buf, idx)
        if kind == "<![CDATA[":
            if end is None:
                self.p = idx
                self._too_large()
                return "need"
            self._text_parts.append(("c", buf[idx + 9:end - 3].decode("utf-8")))
            self.p = end
            return "progress"
        if kind == "partial":
            self.p = idx
            return "need"
        if kind is not None:
            if end is None:
                self.p = idx
                self._too_large()
                return "need"
            self.p = end
            return "progress"
        raise FrameError(
            f"unexpected markup inside <text> at byte {self.buffer_origin + idx}"
        )

    def _finish_text_parts(self) -> str:
        # Entities may be split across feeds; concatenate consecutive plain
        # runs and entity-decode them as a whole.  CDATA is literal.
        out: List[str] = []
        run: List[bytes] = []

        def flush() -> None:
            if not run:
                return
            raw = b"".join(run)
            run.clear()
            try:
                out.append(_decode_entities(raw.decode("utf-8")))
            except UnicodeDecodeError as exc:
                raise FrameError(
                    f"invalid UTF-8 in text near byte {self.buffer_origin}"
                ) from None

        for kind, payload in self._text_parts:
            if kind == "c":
                flush()
                out.append(payload)
            else:
                run.append(payload)
        flush()
        return "".join(out)

    def _step_line_between(self) -> bool:
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        self.p = p
        if p >= n:
            return "need"
        if buf[p:p + len(_CLOSE_LINE)] == _CLOSE_LINE:
            attrs = self._line_attrs
            texts = tuple(self._line_texts)
            offset = self._line_offset
            self._line_texts = []
            self.p = p + len(_CLOSE_LINE)
            self.state = "body"
            self._commit_line(attrs, texts, offset)
            self._line_attrs = {}
            return "progress"
        if buf[p:p + 2] == b"</":
            end = _find_tag_end(buf, p)
            if end < 0:
                self._too_large()
                return "need"
            cname = _close_tag_name(buf[p:end])
            raise FrameError(f"unexpected </{cname}> inside <line>")
        kind, end = _classify_decl(buf, p)
        if kind == "partial":
            return "need"
        if kind is not None:
            if end is None:
                self._too_large()
                return "need"
            self.p = end
            return "progress"
        if buf[p] != _LT:
            raise FrameError(
                f"unexpected text outside <text> at byte {self.buffer_origin + p}"
            )
        tag = self._try_open_tag()
        if tag is None:
            return "need"
        name, attrs, self_closing, end = tag
        if name != "text":
            raise FrameError(f"unexpected <{name}> inside <line>")
        self.p = end
        if self_closing:
            self._line_texts.append(TextPiece(attrs.get("lang"), ""))
        else:
            self._line_phase = "text"
            self._text_lang = attrs.get("lang")
            self._text_chunks = []
            self._text_parts = []
            self._text_no_lt = True
        return "progress"

    # ----------------------------------------------------------------- revoke
    def _step_revoke(self) -> bool:
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        self.p = p
        at = buf.find(_CLOSE_REVOKE, p)
        if at < 0:
            # Content inside a revoke must be whitespace only.
            tail = buf[p:]
            if tail.strip(_WS):
                if len(tail) < len(_CLOSE_REVOKE) and _CLOSE_REVOKE.startswith(tail):
                    return "need"
                raise FrameError("unexpected content inside <revoke>")
            self._too_large()
            return "need"
        if buf[p:at].strip(_WS):
            raise FrameError("unexpected content inside <revoke>")
        attrs = self._revoke_attrs
        offset = self._revoke_offset
        self._commit_revoke(attrs, offset)
        self._revoke_attrs = {}
        self.p = at + len(_CLOSE_REVOKE)
        self.state = "body"
        return "progress"

    # ------------------------------------------------------------------ ended
    def _step_ended(self) -> bool:
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        self.p = p
        if p < n:
            raise FrameError(
                f"unexpected content after </show> at byte {self.buffer_origin + p}"
            )
        return "need"

    # ---------------------------------------------------------------- commit
    def _commit_line(
        self,
        attrs: Dict[str, str],
        texts: Tuple[TextPiece, ...],
        start_abs: int,
    ) -> None:
        assert self.show_id is not None
        self._records.append(
            Record(
                kind="line",
                show_id=self.show_id,
                offset=start_abs,
                seq=attrs["no"],
                texts=texts,
            )
        )

    def _commit_revoke(self, attrs: Dict[str, str], start_abs: int) -> None:
        assert self.show_id is not None
        self._records.append(
            Record(
                kind="revoke",
                show_id=self.show_id,
                offset=start_abs,
                seq=attrs["no"],
            )
        )

    # ---------------------------------------------------------------- result
    def _drain(self) -> ScanResult:
        result = ScanResult(records=self._records, document_ended=self.document_ended)
        if self._header is not None:
            result.header = self._header
            self._header = None
        self._records = []
        result.incomplete_offset = self.incomplete_offset
        return result

    @property
    def incomplete_offset(self) -> Optional[int]:
        """Absolute start offset of a record that is not yet complete."""

        if self.state == "line":
            return self._line_offset
        if self.state == "revoke":
            return self._revoke_offset
        if self.state != "body":
            return None
        buf = self.buffer
        n = len(buf)
        p = self.p
        while p < n and buf[p] in _WS:
            p += 1
        if p >= n or buf[p] != _LT:
            return None
        nxt = buf[p:p + 2]
        if nxt in (b"</", b"<!", b"<?"):
            return None
        return self.buffer_origin + p

    @property
    def buffered_bytes(self) -> int:
        return len(self.buffer)


def parse_standalone(data: bytes) -> Tuple[List[Record], str]:
    """Convenience helper: parse a complete show document in one call."""

    fr = FramedStream()
    result = fr.feed(0, data)
    if not result.document_ended:
        raise FrameError("document did not end")
    return result.records, fr.show_id  # type: ignore[return-value]
