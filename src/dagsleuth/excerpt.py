"""Cut an Airflow task log down to the part that explains the failure.

A failed task log is often thousands of lines long, and most of it is noise:
start-up messages, dependency checks, progress output. Before a language model
looks at a failure, DAGSleuth keeps only what matters:

* the traceback of the error that ended the task,
* the first error line and a few lines around it,
* the last lines of the log,
* an error signature that stays the same when the same failure happens again,
  even with different timestamps, ids or values.

Both log styles are supported: the plain text lines of Airflow 2 and the JSON
lines that Airflow 3 writes with structlog. The module has no dependencies
outside the standard library.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field

TRACEBACK_START = "Traceback (most recent call last):"

# The line that ends a traceback: "ValueError: bad", "airflow.exceptions.AirflowException: x",
# "BadRequest: 400 ..." or a bare name such as "KeyboardInterrupt". Python prints it as the
# first unindented line after the frames, so a loose pattern is safe there.
_EXCEPTION_LINE = re.compile(r"^(?P<type>[A-Za-z_][\w.]*)(?::\s?(?P<message>.*))?$")

# Airflow 2 style: "[2026-12-22T02:00:13.123+0000] {taskinstance.py:2731} ERROR - Task failed"
_AIRFLOW2_LINE = re.compile(r"^\[(?P<ts>[^\]]+)\]\s+\{(?P<source>[^}]*)\}\s+(?P<level>[A-Z]+)\s+-\s?(?P<msg>.*)$")
_ERROR_LEVELS = {"ERROR", "CRITICAL", "FATAL"}

# Values that change between two runs of the same failure.
_VOLATILE = [
    (re.compile(r"\b\d{4}-\d{2}-\d{2}[T ][\d:.,]+(?:[+-]\d{2}:?\d{2}|Z)?\b"), "<ts>"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<uuid>"),
    (re.compile(r"\b0x[0-9a-f]+\b", re.I), "<hex>"),
    (re.compile(r"\b[0-9a-f]{16,}\b", re.I), "<hex>"),
    (re.compile(r"(?:/[\w.\-]+){2,}"), "<path>"),
    (re.compile(r"'[^']*'"), "'<str>'"),
    (re.compile(r'"[^"]*"'), '"<str>"'),
    (re.compile(r"\b\d+(?:\.\d+)?\b"), "<n>"),
]


@dataclass
class Excerpt:
    """The failing part of one task log."""

    found: bool
    exception_type: str | None = None
    exception_message: str | None = None
    error_line_number: int | None = None
    error_line: str | None = None
    signature: str | None = None
    traceback: list[str] = field(default_factory=list)
    context: list[str] = field(default_factory=list)
    tail: list[str] = field(default_factory=list)
    total_lines: int = 0

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    def render(self) -> str:
        """The excerpt as plain text, the way a model or a person should read it."""
        if not self.found:
            return f"No error found in {self.total_lines} log lines.\n\n" + "\n".join(self.tail)
        parts = [
            f"Error: {self.exception_type or 'unknown'}: {self.exception_message or ''}".rstrip(": "),
            f"Signature: {self.signature}",
            f"First error at line {self.error_line_number} of {self.total_lines}",
        ]
        if self.traceback:
            parts += ["", "Traceback:", *self.traceback]
        if self.context:
            parts += ["", "Around the first error:", *self.context]
        if self.tail:
            parts += ["", "End of the log:", *self.tail]
        return "\n".join(parts)


def _from_json_line(raw: str) -> tuple[str, str | None, list[str], dict[int, str]]:
    """Turn one Airflow 3 JSON log line into text, its level, traceback lines and full exception messages.

    The last item maps the position of each exception line inside the traceback lines to the
    exception's whole message, because a message can span several lines.
    """
    try:
        record = json.loads(raw)
    except ValueError:
        return raw, None, [], {}
    if not isinstance(record, dict) or "event" not in record:
        return raw, None, [], {}
    level = str(record.get("level", "")).upper() or None
    logger = record.get("logger")
    text = " ".join(
        str(p) for p in (record.get("timestamp"), level, f"{logger}:" if logger else None, record.get("event")) if p
    )
    tb: list[str] = []
    messages: dict[int, str] = {}
    # Airflow 3 writes the traceback as "error_detail"; plain structlog uses "exception".
    details = record.get("error_detail") or record.get("exception")
    if isinstance(details, list):
        for detail in details:
            if not isinstance(detail, dict):
                continue
            tb.append(TRACEBACK_START)
            for frame in detail.get("frames") or []:
                if isinstance(frame, dict):
                    tb.append(f'  File "{frame.get("filename")}", line {frame.get("lineno")}, in {frame.get("name")}')
                    if frame.get("line"):
                        tb.append(f"    {frame['line']}")
            exc_type = str(detail.get("exc_type") or "Exception")
            exc_value = str(detail.get("exc_value") or "")
            first, _, rest = exc_value.partition("\n")
            tb.append(f"{exc_type}: {first}" if first else exc_type)
            if exc_value:
                messages[len(tb) - 1] = exc_value
            tb.extend(f"    {line}" for line in rest.splitlines())
    return text, level, tb, messages


def _normalise(lines: list[str]) -> tuple[list[str], list[str | None], dict[int, str]]:
    """Expand JSON lines into text lines, with a level for each line where one is known
    and the whole message of each exception line that came from a JSON record."""
    out: list[str] = []
    levels: list[str | None] = []
    messages: dict[int, str] = {}
    for raw in lines:
        stripped = raw.strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            text, level, tb, tb_messages = _from_json_line(stripped)
            out.append(text)
            levels.append(level)
            for offset, message in tb_messages.items():
                messages[len(out) + offset] = message
            out.extend(tb)
            levels.extend([None] * len(tb))
            continue
        match = _AIRFLOW2_LINE.match(raw)
        out.append(raw.rstrip("\n"))
        levels.append(match.group("level") if match else None)
    return out, levels, messages


def _strip_prefix(line: str) -> str:
    """Remove an Airflow 2 prefix so a traceback line inside a log line can be read."""
    match = _AIRFLOW2_LINE.match(line)
    return match.group("msg") if match else line


def _match_exception(line: str) -> re.Match[str] | None:
    return _EXCEPTION_LINE.match(_strip_prefix(line).strip())


def _tracebacks(lines: list[str]) -> list[tuple[int, int]]:
    """Find each traceback as (first line index, exception line index)."""
    found = []
    i = 0
    while i < len(lines):
        if _strip_prefix(lines[i]).strip() == TRACEBACK_START:
            start = i
            j = i + 1
            while j < len(lines):
                body = _strip_prefix(lines[j])
                if body.startswith((" ", "\t")) or not body.strip():
                    j += 1
                    continue
                if _match_exception(lines[j]):
                    found.append((start, j))
                break
            i = j
        i += 1
    return found


def signature_of(exception_type: str | None, message: str | None) -> str:
    """A short id that is the same for repeats of one failure, whatever the run."""
    text = message or ""
    for pattern, token in _VOLATILE:
        text = pattern.sub(token, text)
    key = f"{exception_type or 'unknown'}|{text.strip().lower()}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]


def extract(log_text: str, *, context: int = 5, tail: int = 200, max_traceback: int = 60) -> Excerpt:
    """Return the failing part of an Airflow task log.

    ``context`` lines are kept on each side of the first error, the last ``tail``
    lines of the log are kept, and a long traceback keeps its first and last
    frames up to ``max_traceback`` lines.
    """
    lines, levels, full_messages = _normalise(log_text.splitlines())
    total = len(lines)
    tail_lines = lines[-tail:] if tail > 0 else []

    blocks = _tracebacks(lines)
    first_error = next((i for i, lvl in enumerate(levels) if lvl in _ERROR_LEVELS), None)

    if not blocks and first_error is None:
        return Excerpt(found=False, total_lines=total, tail=tail_lines)

    exc_type = exc_message = None
    tb: list[str] = []
    if blocks:
        # The last traceback is the one that ended the task; chained ones come before it.
        start, end = blocks[-1]
        if len(blocks) > 1:
            start = blocks[0][0]
        stop = end + 1
        while stop < total and end in full_messages and lines[stop].startswith("    "):
            stop += 1
        tb = [_strip_prefix(line) for line in lines[start:stop]]
        if len(tb) > max_traceback:
            half = max_traceback // 2
            tb = tb[:half] + [f"... {len(tb) - 2 * half} lines left out ..."] + tb[-half:]
        match = _match_exception(lines[end])
        if match:
            exc_type = match.group("type")
            exc_message = full_messages.get(end) or (match.group("message") or "").strip() or None

    anchor = first_error if first_error is not None else blocks[0][0]
    if first_error is not None and blocks:
        anchor = min(first_error, blocks[0][0])
    error_line = lines[anchor]
    if exc_type is None:
        exc_message = _strip_prefix(error_line).strip()

    lo, hi = max(0, anchor - context), min(total, anchor + context + 1)
    return Excerpt(
        found=True,
        exception_type=exc_type,
        exception_message=exc_message,
        error_line_number=anchor + 1,
        error_line=error_line,
        signature=signature_of(exc_type, exc_message),
        traceback=tb,
        context=[f"{n + 1:>6}  {lines[n]}" for n in range(lo, hi)],
        tail=tail_lines,
        total_lines=total,
    )
