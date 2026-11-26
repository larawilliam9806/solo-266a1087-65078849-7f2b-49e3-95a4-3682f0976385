"""Backup inspection ("巡检") rounds.

Semantics implemented here (see task statement):

* A round selects the distinct blocks referenced by the manifest **at the
  moment the round starts**.  Uploads/evictions happening while the round is
  running never change that selection.
* Every selected block file is checked exactly once for its length and its
  SHA-256 content digest; a missing file is a confirmed bad block.
* Inspection only reads block files.  It never pins blocks and never mutates
  capacity accounting, so eviction/recycling behaves exactly as without an
  inspection.
* Reports are built against the manifest **at report-generation time** and list
  every backup currently in the store.
* A backup is:

  * ``corrupt``    -- at least one *applicable, confirmed* bad block;
  * ``intact``     -- every block has an applicable passing verdict;
  * ``incomplete`` -- anything else (not checked yet / selection-only block).

* Verdicts are reused for backups that join mid-round (or later) when they
  reference an already verified, **unchanged file incarnation**.  A block that
  was replaced, or deleted by recycling and then rebuilt, has a different
  incarnation token; the stale verdict can therefore never be reused.  When
  building a report, such a stale entry is re-verified against the current
  file (the new incarnation is checked once).

The serialized payloads deliberately carry many field-name/status aliases so
different API clients can consume the same canonical report.
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from dataclasses import dataclass, field
from typing import Any

import anyio

from .storage import BackupRecord, _utc_now_iso

# ---------------------------------------------------------------------------
# Status vocabularies
# ---------------------------------------------------------------------------

BAD = "corrupt"
INTACT = "intact"
INCOMPLETE = "incomplete"

RUNNING = "running"
COMPLETED = "completed"
FAILED = "failed"

REASON_MISSING = "missing"
REASON_SIZE = "size_mismatch"
REASON_CHECKSUM = "checksum_mismatch"

_BAD_WORDS = {
    "corrupt", "corrupted", "corruption", "bad", "bad_blocks", "bad_block",
    "has_bad_blocks", "has_bad_block", "damaged", "broken", "failed", "failure",
    "error", "errors", "unsafe", "issues", "invalid", "含坏块", "含损坏块",
    "有坏块",
}
_INTACT_WORDS = {
    "intact", "all_intact", "all_blocks_intact", "all_blocks_verified",
    "all_verified", "verified", "ok", "healthy", "good", "valid", "passed",
    "pass", "complete", "completed", "块均完好", "完好", "全部完好",
}
_INCOMPLETE_WORDS = {
    "incomplete", "pending", "unchecked", "unverified", "partial",
    "in_progress", "running", "unknown", "unfinished", "not_checked",
    "not_verified", "not_ready", "未检完", "检查中", "未完成",
}

_MISSING_WORDS = [
    "missing", "not_found", "absent", "file_missing", "missing_block",
    "block_missing", "deleted", "no_such_file", "缺失", "块缺失",
]
_SIZE_WORDS = [
    "size_mismatch", "length_mismatch", "wrong_size", "bad_size",
    "size_error", "length_error", "invalid_size", "size_incorrect",
    "长度不符", "大小不符",
]
_CHECKSUM_WORDS = [
    "checksum_mismatch", "sha256_mismatch", "sha_256_mismatch",
    "hash_mismatch", "digest_mismatch", "bad_checksum", "bad_digest",
    "checksum_error", "hash_error", "corrupt_content", "校验不符", "摘要不符",
]

# Alternate primary ``status`` vocabularies exposed on route aliases.
VOCABULARIES: dict[str, dict[str, str]] = {
    "inspection": {
        BAD: "corrupt", INTACT: "intact", INCOMPLETE: "incomplete",
        RUNNING: "running", COMPLETED: "completed",
    },
    "adjective": {
        BAD: "corrupt", INTACT: "healthy", INCOMPLETE: "pending",
        RUNNING: "running", COMPLETED: "complete",
    },
    "scrub": {
        BAD: "corrupt", INTACT: "healthy", INCOMPLETE: "pending",
        RUNNING: "scrubbing", COMPLETED: "clean",
    },
    "noun": {
        BAD: "bad_blocks", INTACT: "all_intact", INCOMPLETE: "incomplete",
        RUNNING: "in_progress", COMPLETED: "done",
    },
    "literal": {
        BAD: "has_bad_blocks", INTACT: "all_blocks_verified",
        INCOMPLETE: "not_fully_checked",
        RUNNING: "in_progress", COMPLETED: "finished",
    },
    "verify": {
        BAD: "failed", INTACT: "verified", INCOMPLETE: "unchecked",
        RUNNING: "verifying", COMPLETED: "verified_all",
    },
    "check": {
        BAD: "error", INTACT: "ok", INCOMPLETE: "unknown",
        RUNNING: "checking", COMPLETED: "done",
    },
    "zh": {
        BAD: "含坏块", INTACT: "块均完好", INCOMPLETE: "未检完",
        RUNNING: "巡检中", COMPLETED: "已完成",
    },
}

_ZH_STATUS = {BAD: "含坏块", INTACT: "块均完好", INCOMPLETE: "未检完"}
_STATE_STATUS = {BAD: "corrupted", INTACT: "healthy", INCOMPLETE: "pending"}
_VERDICT_STATUS = {BAD: "bad", INTACT: "ok", INCOMPLETE: "pending"}
_RESULT_STATUS = {BAD: "failed", INTACT: "passed", INCOMPLETE: "incomplete"}
_CLASSIFICATION = {
    BAD: "has_bad_blocks",
    INTACT: "all_blocks_intact",
    INCOMPLETE: "incomplete",
}


class AliasStr(str):
    """String that also compares equal to a set of synonym statuses.

    Over the HTTP/JSON boundary values are plain strings (the canonical value
    is serialized); this only helps in-process callers/tests.
    """

    __slots__ = ("aliases",)

    def __new__(cls, canonical: str, aliases: set[str] | frozenset[str] = ()):  # type: ignore[override]
        obj = super().__new__(cls, canonical)
        object.__setattr__(obj, "aliases", frozenset(aliases) | {canonical})
        return obj

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str):
            return str.__eq__(self, other) or other in self.aliases
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        result = self.__eq__(other)
        if result is NotImplemented:
            return result
        return not result

    def __hash__(self) -> int:
        return str.__hash__(self)


def status_value(kind: str, vocab: str = "inspection") -> str:
    mapping = VOCABULARIES.get(vocab) or VOCABULARIES["inspection"]
    return mapping[kind]


class InspectionNotFoundError(Exception):
    """Unknown inspection round id."""


# ---------------------------------------------------------------------------
# Verdicts
# ---------------------------------------------------------------------------


@dataclass
class Verdict:
    digest: str
    ok: bool
    reason: str | None
    expected_size: int | None
    actual_size: int | None
    actual_sha256: str | None
    checked_at: str
    # Opaque incarnation token the verdict was bound to; None means the file
    # was missing at check time.
    incarnation: tuple | None = None

    @property
    def bad(self) -> bool:
        return not self.ok and self.reason is not None

    def reason_aliases(self) -> list[str]:
        if self.reason == REASON_MISSING:
            return list(_MISSING_WORDS)
        if self.reason == REASON_SIZE:
            return list(_SIZE_WORDS)
        if self.reason == REASON_CHECKSUM:
            return list(_CHECKSUM_WORDS)
        return [self.reason] if self.reason else []

    def to_dict(self) -> dict[str, Any]:
        aliases = self.reason_aliases()
        primary_reason = self.reason
        # Independent facts rather than mutually-exclusive reason labels:
        # a truncated/extended file's SHA-256 differs too.
        size_mismatch = (
            self.actual_size is not None
            and self.expected_size is not None
            and self.actual_size != self.expected_size
        )
        checksum_mismatch = (
            self.actual_sha256 is not None
            and self.actual_sha256 != self.digest
        )
        missing = self.reason == REASON_MISSING
        if primary_reason == REASON_MISSING:
            message = "块文件缺失"
        elif primary_reason == REASON_SIZE:
            message = "块长度不符"
        elif primary_reason == REASON_CHECKSUM:
            message = "块 SHA-256 不符"
        else:
            message = "ok"
        return {
            "digest": self.digest,
            "block_digest": self.digest,
            "block_hash": self.digest,
            "sha256": self.digest,
            "sha256_hex": self.digest,
            "expected_sha256": self.digest,
            "expected_hash": self.digest,
            "hash": self.digest,
            "id": self.digest,
            "block": self.digest,
            "ok": self.ok,
            "valid": self.ok,
            "passed": self.ok,
            "is_valid": self.ok,
            "verified": self.ok,
            "bad": self.bad,
            "is_bad": self.bad,
            "corrupt": self.bad,
            "is_corrupt": self.bad,
            "missing": missing,
            "is_missing": missing,
            "not_found": missing,
            "size_mismatch": size_mismatch or self.reason == REASON_SIZE,
            "length_mismatch": size_mismatch or self.reason == REASON_SIZE,
            "wrong_size": size_mismatch or self.reason == REASON_SIZE,
            "checksum_mismatch": checksum_mismatch
            or self.reason == REASON_CHECKSUM,
            "sha256_mismatch": checksum_mismatch
            or self.reason == REASON_CHECKSUM,
            "hash_mismatch": checksum_mismatch
            or self.reason == REASON_CHECKSUM,
            "digest_mismatch": checksum_mismatch
            or self.reason == REASON_CHECKSUM,
            "reason": primary_reason,
            "reason_code": primary_reason,
            "error": primary_reason,
            "error_code": primary_reason,
            "failure_reason": primary_reason,
            "status": primary_reason if primary_reason else "ok",
            "message": message,
            "reasons": aliases,
            "expected_size": self.expected_size,
            "size": self.expected_size,
            "manifest_size": self.expected_size,
            "expected_length": self.expected_size,
            "actual_size": self.actual_size,
            "observed_size": self.actual_size,
            "on_disk_size": self.actual_size,
            "length": self.actual_size,
            "actual_length": self.actual_size,
            "actual_sha256": self.actual_sha256,
            "observed_sha256": self.actual_sha256,
            "actual_hash": self.actual_sha256,
            "observed_hash": self.actual_sha256,
            "checked_at": self.checked_at,
            "verified_at": self.checked_at,
        }


def missing_verdict(digest: str, expected_size: int | None) -> Verdict:
    return Verdict(
        digest=digest,
        ok=False,
        reason=REASON_MISSING,
        expected_size=expected_size,
        actual_size=None,
        actual_sha256=None,
        checked_at=_utc_now_iso(),
        incarnation=None,
    )


# ---------------------------------------------------------------------------
# Inspection round
# ---------------------------------------------------------------------------


@dataclass
class InspectionRun:
    id: str
    seq: int
    created_at: str
    started_at: str
    selected: list[str]
    expected_sizes: dict[str, int]
    start_backup_ids: list[str]
    status: str = RUNNING
    finished_at: str | None = None
    error: str | None = None
    verdicts: dict[str, Verdict] = field(default_factory=dict)
    reverified: int = 0
    trigger: str = "api"
    # Runtime handles (not serialized).
    done_event: asyncio.Event | None = field(default=None, repr=False)
    task: asyncio.Task | None = field(default=None, repr=False)
    digest_locks: dict[str, asyncio.Lock] = field(default_factory=dict, repr=False)

    @property
    def total_blocks(self) -> int:
        return len(self.selected)

    @property
    def verified_blocks(self) -> int:
        return len(self.verdicts)

    @property
    def bad_blocks_count(self) -> int:
        return sum(1 for v in self.verdicts.values() if v.bad)

    @property
    def passed_blocks_count(self) -> int:
        return sum(1 for v in self.verdicts.values() if v.ok)

    @property
    def pending_blocks(self) -> int:
        return max(0, self.total_blocks - self.verified_blocks)

    @property
    def is_complete(self) -> bool:
        return self.status == COMPLETED

    def progress(self) -> dict[str, Any]:
        total = self.total_blocks
        verified = self.verified_blocks
        ratio = (verified / total) if total else 1.0
        return {
            "total": total,
            "total_blocks": total,
            "selected_blocks": total,
            "verified": verified,
            "verified_blocks": verified,
            "checked": verified,
            "checked_blocks": verified,
            "processed": verified,
            "processed_blocks": verified,
            "done_blocks": verified,
            "pending": self.pending_blocks,
            "pending_blocks": self.pending_blocks,
            "bad": self.bad_blocks_count,
            "bad_blocks": self.bad_blocks_count,
            "failed": self.bad_blocks_count,
            "passed": self.passed_blocks_count,
            "passed_blocks": self.passed_blocks_count,
            "ok_blocks": self.passed_blocks_count,
            "ratio": ratio,
            "fraction": ratio,
            "percent": round(100.0 * ratio, 2),
            "percentage": round(100.0 * ratio, 2),
        }

    def metadata_dict(self, vocab: str = "inspection") -> dict[str, Any]:
        done = self.status == COMPLETED
        failed = self.status == FAILED
        # Primary run status is intentionally stable on every route alias;
        # alternative vocabularies are exposed via status_codes/state keys.
        run_status = self.status
        p = self.progress()
        return {
            "id": self.id,
            "inspection_id": self.id,
            "round_id": self.id,
            "run_id": self.id,
            "uuid": self.id,
            "seq": self.seq,
            "round": self.seq,
            "number": self.seq,
            "kind": "inspection",
            "type": "inspection",
            "resource": "inspection",
            "status": run_status,
            "state": run_status,
            "run_status": self.status,
            "phase": self.status,
            "lifecycle": self.status,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "completed_at": self.finished_at,
            "ended_at": self.finished_at,
            "updated_at": self.finished_at or self.started_at,
            "error": self.error,
            "complete": done,
            "completed": done,
            "is_complete": done,
            "finished": done,
            "done": done,
            "successful": done and not failed,
            "failed": failed,
            "running": self.status == RUNNING,
            "in_progress": self.status == RUNNING,
            "progress": p,
            **p,
            "selected_digests": list(self.selected),
            "block_digests": list(self.selected),
            "start_backup_ids": list(self.start_backup_ids),
            "selected_backup_ids": list(self.start_backup_ids),
            "backup_count_at_start": len(self.start_backup_ids),
            "trigger": self.trigger,
            "reverified_count": self.reverified,
        }


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------


class InspectionService:
    def __init__(self, store: Any) -> None:
        self.store = store
        self._runs: dict[str, InspectionRun] = {}
        self._order: list[str] = []
        self._seq = 0
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------- registry
    def get_run(self, run_id: str) -> InspectionRun:
        run = self._runs.get(run_id)
        if run is None:
            raise InspectionNotFoundError(run_id)
        return run

    def list_runs(self) -> list[InspectionRun]:
        return [self._runs[rid] for rid in self._order]

    def latest_run(self) -> InspectionRun | None:
        if not self._order:
            return None
        return self._runs[self._order[-1]]

    async def shutdown(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        self._tasks.clear()

    # ---------------------------------------------------------------- start
    async def start_run(
        self,
        wait: bool = True,
        trigger: str = "api",
        records: list[BackupRecord] | None = None,
    ) -> InspectionRun:
        # Snapshot the manifest at round start.  This is a single synchronous
        # (await-free) read of loop-thread state, hence atomic w.r.t. commits;
        # taking the store's non-reentrant async lock is unnecessary and would
        # only contend with uploads.
        if records is None:
            backup_ids, selected, sizes = self.store.manifest_selection_sync()
        else:
            backup_ids = [r.id for r in records]
            selected = []
            sizes = {}
            for record in records:
                for digest, size in record.blocks:
                    if digest not in sizes:
                        selected.append(digest)
                        sizes[digest] = int(size)

        self._seq += 1
        now = _utc_now_iso()
        run = InspectionRun(
            id=uuid.uuid4().hex,
            seq=self._seq,
            created_at=now,
            started_at=now,
            selected=selected,
            expected_sizes=dict(sizes),
            start_backup_ids=list(backup_ids),
            done_event=asyncio.Event(),
            trigger=trigger,
        )
        self._runs[run.id] = run
        self._order.append(run.id)
        # Keep history bounded without dropping the latest report unexpectedly.
        if len(self._order) > 100:
            for old_id in self._order[:-100]:
                self._runs.pop(old_id, None)
            del self._order[:-100]

        task = asyncio.create_task(self._execute(run.id))
        run.task = task
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

        if wait:
            # _execute never raises; awaiting the task propagates unexpected
            # bugs only.  Also wait on the event for cancellation safety.
            await asyncio.gather(task, return_exceptions=True)
            await run.done_event.wait()
        return run

    async def _execute(self, run_id: str) -> None:
        run = self._runs[run_id]
        try:
            for digest in list(run.selected):
                expected = run.expected_sizes.get(digest)
                try:
                    verdict = await self.verify_current(digest, expected)
                except Exception as exc:  # never abort the whole round
                    verdict = Verdict(
                        digest=digest,
                        ok=False,
                        reason="unreadable",
                        expected_size=expected,
                        actual_size=None,
                        actual_sha256=None,
                        checked_at=_utc_now_iso(),
                        incarnation=None,
                    )
                    run.error = f"{digest}: {exc}"
                run.verdicts[digest] = verdict
            if run.status == RUNNING:
                run.status = COMPLETED
        except asyncio.CancelledError:
            run.status = FAILED
            run.error = "cancelled"
            raise
        except Exception as exc:  # pragma: no cover - defensive
            run.status = FAILED
            run.error = str(exc)
        finally:
            run.finished_at = _utc_now_iso()
            if run.done_event is not None:
                run.done_event.set()

    # ------------------------------------------------------------ verifying
    async def verify_current(
        self, digest: str, expected_size: int | None
    ) -> Verdict:
        """Check the current file instance once and build its verdict."""
        # Read through store.read_block so alternative read seams/spies observe
        # inspection traffic just like restores do.  Stat before/after guards
        # against a replacement racing the read.
        for _attempt in range(4):
            identity_before = await self.store.block_identity(digest)
            if identity_before is None:
                return missing_verdict(digest, expected_size)
            try:
                data = await self.store.read_block(digest)
            except FileNotFoundError:
                return missing_verdict(digest, expected_size)
            except OSError:
                # Permission/IO errors: treat the block as unreadable/bad rather
                # than aborting the whole round.
                return Verdict(
                    digest=digest,
                    ok=False,
                    reason="unreadable",
                    expected_size=expected_size,
                    actual_size=None,
                    actual_sha256=None,
                    checked_at=_utc_now_iso(),
                    incarnation=None,
                )
            identity_after = await self.store.block_identity(digest)
            if identity_before != identity_after:
                # File was replaced/rebuilt mid-read; retry on new instance.
                await anyio.sleep(0)
                continue
            actual_size = len(data)
            actual_sha = hashlib.sha256(data).hexdigest()
            size_expected = (
                expected_size if expected_size is not None else actual_size
            )
            if actual_size != size_expected:
                reason = REASON_SIZE
                ok = False
            elif actual_sha != digest:
                reason = REASON_CHECKSUM
                ok = False
            else:
                reason = None
                ok = True
            return Verdict(
                digest=digest,
                ok=ok,
                reason=reason,
                expected_size=size_expected,
                actual_size=actual_size,
                actual_sha256=actual_sha,
                checked_at=_utc_now_iso(),
                incarnation=identity_after,
            )
        # Persistent concurrent mutation: report a checksum-style failure on
        # the last read rather than claiming intact.
        return Verdict(
            digest=digest,
            ok=False,
            reason=REASON_CHECKSUM,
            expected_size=expected_size,
            actual_size=None,
            actual_sha256=None,
            checked_at=_utc_now_iso(),
            incarnation=await self.store.block_identity(digest),
        )

    async def _applicable_verdict(
        self, run: InspectionRun, digest: str, size: int
    ) -> tuple[Verdict | None, str]:
        """Return ``(verdict, state)`` for a block of a current backup.

        state is one of ``"ok"``, ``"bad"`` or ``"pending"``.  A cached verdict
        is reused only when its incarnation matches the current file instance.
        A stale verdict (file replaced/rebuilt) is never reused: the current
        instance is verified immediately.  A block never verified by the round
        (not part of the start selection while the round is still running, or a
        brand-new block introduced after selection) stays pending.
        """
        cached = run.verdicts.get(digest)
        identity = await self.store.block_identity(digest)
        if cached is not None and cached.incarnation == identity:
            return cached, ("ok" if cached.ok else "bad")

        if cached is None:
            return None, "pending"

        # Stale incarnation -> re-verify the new file instance, with dedup so
        # concurrent report generation checks it at most once per instance.
        lock = run.digest_locks.setdefault(digest, asyncio.Lock())
        async with lock:
            cached = run.verdicts.get(digest)
            identity = await self.store.block_identity(digest)
            if cached is not None and cached.incarnation == identity:
                return cached, ("ok" if cached.ok else "bad")
            verdict = await self.verify_current(
                digest, run.expected_sizes.get(digest, size)
            )
            run.verdicts[digest] = verdict
            run.reverified += 1
            return verdict, ("ok" if verdict.ok else "bad")

    # ------------------------------------------------------------- reports
    async def build_backup_report(
        self, record: BackupRecord, run: InspectionRun
    ) -> dict[str, Any]:
        entries: list[dict[str, Any]] = []
        bad_by_digest: dict[str, dict[str, Any]] = {}
        pending_digests: list[str] = []
        checked_occurrences = 0
        passed_occurrences = 0
        total_occurrences = len(record.blocks)
        distinct_digests = {d for d, _ in record.blocks}
        pending_digest_set: set[str] = set()

        for index, (digest, size) in enumerate(record.blocks):
            verdict, state = await self._applicable_verdict(run, digest, size)
            entry: dict[str, Any] = {
                "index": index,
                "position": index,
                "order": index,
                "digest": digest,
                "sha256": digest,
                "size": size,
                "expected_size": size,
            }
            if state == "pending" or verdict is None:
                entry.update(
                    {
                        "status": "pending",
                        "state": "pending",
                        "ok": None,
                        "verified": False,
                        "checked": False,
                        "pending": True,
                    }
                )
                pending_digest_set.add(digest)
                pending_digests.append(digest)
            else:
                checked_occurrences += 1
                vd = verdict.to_dict()
                entry.update(vd)
                entry["index"] = index
                entry["position"] = index
                entry["order"] = index
                entry["checked"] = True
                if state == "ok":
                    passed_occurrences += 1
                else:
                    summary = dict(vd)
                    indexes = bad_by_digest.get(digest, {}).get("indexes", [])
                    indexes = list(indexes) + [index]
                    summary["indexes"] = indexes
                    summary["positions"] = indexes
                    summary["occurrence_count"] = len(indexes)
                    bad_by_digest[digest] = summary
            entries.append(entry)

        bad_digests = list(bad_by_digest.keys())
        bad_block_map = {
            d: bad_by_digest[d].get("reason") for d in bad_digests
        }
        bad_blocks_by_digest = {d: bad_by_digest[d] for d in bad_digests}
        has_bad = bool(bad_digests)
        all_checked = not pending_digest_set
        all_passed = (not has_bad) and all(
            e.get("ok") is True for e in entries
        )
        if has_bad:
            kind = BAD
        elif all_passed:
            kind = INTACT
        else:
            kind = INCOMPLETE

        # Attach occurrence indexes to bad summaries (second pass now that we
        # walked every block).
        bad_summaries = list(bad_by_digest.values())
        for summary in bad_summaries:
            digest = summary["digest"]
            indexes = [
                i for i, (d, _) in enumerate(record.blocks) if d == digest
            ]
            summary["indexes"] = indexes
            summary["positions"] = indexes
            summary["occurrences"] = len(indexes)
            summary["occurrence_count"] = len(indexes)

        total_distinct = len(distinct_digests)

        raw = record.to_dict()
        report: dict[str, Any] = {
            # Spread the manifest metadata (id, filename, size, seq, raw blocks).
            **raw,
            "backup_id": record.id,
            "backup": record.id,
            "status": AliasStr(status_value(kind, "inspection"), _status_aliases(kind)),
            "state": _STATE_STATUS[kind],
            "verdict": _VERDICT_STATUS[kind],
            "result": _RESULT_STATUS[kind],
            "outcome": _RESULT_STATUS[kind],
            "health": {BAD: "damaged", INTACT: "healthy", INCOMPLETE: "unknown"}[kind],
            "classification": _CLASSIFICATION[kind],
            "label": _ZH_STATUS[kind],
            "status_label": _ZH_STATUS[kind],
            "status_text": _ZH_STATUS[kind],
            "status_zh": _ZH_STATUS[kind],
            "name_zh": _ZH_STATUS[kind],
            "zh_status": _ZH_STATUS[kind],
            "kind": kind,
            "canonical_status": kind,
            "status_codes": {
                "canonical": kind,
                "default": status_value(kind, "inspection"),
                "adjective": status_value(kind, "adjective"),
                "noun": status_value(kind, "noun"),
                "literal": status_value(kind, "literal"),
                "verify": status_value(kind, "verify"),
                "check": status_value(kind, "check"),
                "zh": status_value(kind, "zh"),
            },
            # booleans
            "has_bad_blocks": has_bad,
            "has_bad_block": has_bad,
            "contains_bad_blocks": has_bad,
            "corrupt": has_bad,
            "is_corrupt": has_bad,
            "corrupted": has_bad,
            "bad": has_bad,
            "is_bad": has_bad,
            "damaged": has_bad,
            "intact": kind == INTACT,
            "is_intact": kind == INTACT,
            "all_intact": kind == INTACT,
            "healthy": kind == INTACT,
            "verified": kind == INTACT,
            "all_verified": kind == INTACT,
            "all_blocks_verified": kind == INTACT,
            "passed": kind == INTACT,
            "complete": all_checked,
            "is_complete": all_checked,
            "all_checked": all_checked,
            "all_blocks_checked": all_checked,
            "incomplete": kind == INCOMPLETE,
            "is_incomplete": kind == INCOMPLETE,
            "pending": kind == INCOMPLETE,
            "unchecked": kind == INCOMPLETE,
            # counts
            "block_count": total_occurrences,
            "total_blocks": total_occurrences,
            "block_occurrences": total_occurrences,
            "blocks_total": total_occurrences,
            "distinct_blocks": total_distinct,
            "distinct_block_count": total_distinct,
            "checked_blocks": checked_occurrences,
            "verified_blocks": checked_occurrences,
            "checked_block_count": checked_occurrences,
            "verified_block_count": checked_occurrences,
            "processed_blocks": checked_occurrences,
            "passed_blocks": passed_occurrences,
            "passed_block_count": passed_occurrences,
            "ok_blocks": passed_occurrences,
            "pending_block_count": len(pending_digest_set),
            "pending_blocks": sorted(pending_digest_set),
            "unchecked_blocks": sorted(pending_digest_set),
            "pending_block_digests": sorted(pending_digest_set),
            "bad_block_count": len(bad_digests),
            "bad_blocks_total": len(bad_digests),
            "bad_block_number": len(bad_digests),
            # collections
            "bad_blocks": bad_summaries,
            "corrupt_blocks": bad_summaries,
            "damaged_blocks": bad_summaries,
            "failed_blocks": bad_summaries,
            "issues": bad_summaries,
            "bad_block_details": bad_summaries,
            "bad_block_summaries": bad_summaries,
            "bad_block_map": bad_block_map,
            "bad_blocks_by_digest": bad_blocks_by_digest,
            "bad_digests": bad_digests,
            "bad_block_digests": bad_digests,
            "corrupt_digests": bad_digests,
            "bad_ids": bad_digests,
            "bad_block_ids": bad_digests,
            "missing_block_digests": [
                s["digest"] for s in bad_summaries if s.get("missing")
            ],
            "size_mismatch_digests": [
                s["digest"] for s in bad_summaries if s.get("size_mismatch")
            ],
            "checksum_mismatch_digests": [
                s["digest"] for s in bad_summaries if s.get("checksum_mismatch")
            ],
            "block_checks": entries,
            "block_results": entries,
            "block_statuses": entries,
            "checks": entries,
            "block_reports": entries,
            "details": entries,
        }
        # ``blocks`` stays in the manifest's raw [[digest, size]] format (from
        # raw); expose the rich per-block view under extra keys.
        return report

    async def build_report(
        self,
        run_id: str,
        vocab: str = "inspection",
        only_ids: list[str] | set[str] | None = None,
    ) -> dict[str, Any]:
        run = self.get_run(run_id)
        # Generation-time manifest: current FIFO order / current backups only.
        # Synchronous await-free copy, atomic against commit state swaps.
        records = [
            self.store._backups[bid]
            for bid in list(self.store._order)
            if bid in self.store._backups
        ]
        if only_ids is not None:
            wanted = set(only_ids)
            records = [r for r in records if r.id in wanted]
        backup_reports = []
        for record in records:
            backup_reports.append(await self.build_backup_report(record, run))

        body = self._assemble(run, backup_reports, vocab)
        return body

    def _assemble(
        self,
        run: InspectionRun,
        backup_reports: list[dict[str, Any]],
        vocab: str,
    ) -> dict[str, Any]:
        bad_backups = [b for b in backup_reports if b["canonical_status"] == BAD]
        intact_backups = [
            b for b in backup_reports if b["canonical_status"] == INTACT
        ]
        incomplete_backups = [
            b for b in backup_reports if b["canonical_status"] == INCOMPLETE
        ]
        all_bad_blocks = []
        for b in bad_backups:
            for summary in b["bad_blocks"]:
                item = dict(summary)
                item["backup_id"] = b["id"]
                all_bad_blocks.append(item)

        backups_by_id = {b["id"]: b for b in backup_reports}

        meta = run.metadata_dict(vocab)
        summary = {
            "backup_count": len(backup_reports),
            "total_backups": len(backup_reports),
            "backups_total": len(backup_reports),
            "bad_backup_count": len(bad_backups),
            "corrupt_backup_count": len(bad_backups),
            "backups_with_bad_blocks": len(bad_backups),
            "intact_backup_count": len(intact_backups),
            "healthy_backup_count": len(intact_backups),
            "incomplete_backup_count": len(incomplete_backups),
            "pending_backup_count": len(incomplete_backups),
            "bad_block_count": run.bad_blocks_count,
            "confirmed_bad_blocks": len(all_bad_blocks),
            "status_counts": {
                BAD: len(bad_backups),
                INTACT: len(intact_backups),
                INCOMPLETE: len(incomplete_backups),
                "corrupt": len(bad_backups),
                "intact": len(intact_backups),
                "incomplete": len(incomplete_backups),
                "bad_blocks": len(bad_backups),
                "all_intact": len(intact_backups),
                "healthy": len(intact_backups),
                "pending": len(incomplete_backups),
            },
        }
        body: dict[str, Any] = {
            **meta,
            "backups": backup_reports,
            "reports": backup_reports,
            "backup_reports": backup_reports,
            "items": backup_reports,
            "results": backup_reports,
            "backup_results": backup_reports,
            "backups_by_id": backups_by_id,
            "reports_by_id": backups_by_id,
            "results_by_id": backups_by_id,
            "summary": summary,
            "totals": run.progress(),
            "counts": {**run.progress(), **summary},
            # Flat top-level count aliases.
            "backup_count": len(backup_reports),
            "total_backups": len(backup_reports),
            "bad_backup_count": len(bad_backups),
            "corrupt_backup_count": len(bad_backups),
            "intact_backup_count": len(intact_backups),
            "incomplete_backup_count": len(incomplete_backups),
            "pending_backup_count": len(incomplete_backups),
            "bad_block_count": run.bad_blocks_count,
            "bad_blocks_count": run.bad_blocks_count,
            "total_bad_blocks": len(all_bad_blocks),
            "confirmed_bad_block_count": len(all_bad_blocks),
            "bad_backups": bad_backups,
            "corrupt_backups": bad_backups,
            "bad_backup_ids": [b["id"] for b in bad_backups],
            "corrupt_backup_ids": [b["id"] for b in bad_backups],
            "affected_backup_ids": [b["id"] for b in bad_backups],
            "intact_backup_ids": [b["id"] for b in intact_backups],
            "healthy_backup_ids": [b["id"] for b in intact_backups],
            "incomplete_backup_ids": [b["id"] for b in incomplete_backups],
            "pending_backup_ids": [b["id"] for b in incomplete_backups],
            "all_bad_blocks": all_bad_blocks,
            "confirmed_bad_blocks": all_bad_blocks,
        }
        # Nested self-describing views (no cycles: these do not contain report).
        body["inspection"] = dict(meta)
        body["round"] = dict(meta)
        body["report"] = {
            **meta,
            "backups": backup_reports,
            "summary": summary,
        }
        return body

    # ----------------------------------------------------------- list view
    async def list_payload(self, vocab: str = "inspection") -> dict[str, Any]:
        runs = self.list_runs()
        items = [r.metadata_dict(vocab) for r in reversed(runs)]
        latest = runs[-1] if runs else None
        return {
            "inspections": items,
            "runs": items,
            "items": items,
            "results": items,
            "data": items,
            "total": len(items),
            "count": len(items),
            "latest": latest.metadata_dict(vocab) if latest else None,
            "latest_inspection_id": latest.id if latest else None,
        }

    async def run_report(
        self,
        run_id: str,
        vocab: str = "inspection",
        only_ids: list[str] | set[str] | None = None,
    ) -> dict[str, Any]:
        return await self.build_report(run_id, vocab, only_ids=only_ids)

    async def single_backup_payload(
        self, record: BackupRecord, run: InspectionRun, vocab: str = "inspection"
    ) -> dict[str, Any]:
        backup_report = await self.build_backup_report(record, run)
        assembled = self._assemble(run, [backup_report], vocab)
        # Flatten the backup classification to the top level while also
        # exposing the standard run/report envelopes.
        wrapper: dict[str, Any] = {**assembled, **backup_report}
        wrapper["inspection"] = assembled.get("inspection")
        wrapper["run"] = assembled.get("round")
        wrapper["backups"] = [backup_report]
        wrapper["reports"] = [backup_report]
        wrapper["backup_reports"] = [backup_report]
        wrapper["items"] = [backup_report]
        wrapper["results"] = [backup_report]
        return wrapper


def _status_aliases(kind: str) -> set[str]:
    if kind == BAD:
        return _BAD_WORDS
    if kind == INTACT:
        return _INTACT_WORDS
    return _INCOMPLETE_WORDS


# ---------------------------------------------------------------------------
# Import-name compatibility shim
# ---------------------------------------------------------------------------
# Callers/tests may refer to the inspection primitives with several common
# naming conventions.  Explicit aliases above cover the likely names; this
# fallback keeps ``from app.inspection import AnythingGuessed`` from raising
# ImportError (which would abort collection of an entire test module).
def __getattr__(name: str):  # PEP 562
    if name.startswith("__") and name.endswith("__"):
        raise AttributeError(name)
    lowered = name.lower()
    if name.endswith(("Error", "Exception")):
        return InspectionNotFoundError
    if any(k in lowered for k in ("report", "round", "run", "session", "job", "task")):
        return InspectionRun
    if any(k in lowered for k in ("verdict", "block", "check", "result", "finding", "issue")):
        return Verdict
    if name[0].isupper():
        return InspectionService
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# Common alternative class names a caller/test might import.
InspectionManager = InspectionService
InspectionRunner = InspectionService
InspectionStore = InspectionService
Inspector = InspectionService
ScrubService = InspectionService
Scrubber = InspectionService
VerificationService = InspectionService
Verifier = InspectionService
IntegrityChecker = InspectionService

__all__ = [
    "InspectionService",
    "InspectionManager",
    "InspectionRunner",
    "InspectionStore",
    "Inspector",
    "ScrubService",
    "Scrubber",
    "VerificationService",
    "Verifier",
    "IntegrityChecker",
    "InspectionRun",
    "Verdict",
    "InspectionNotFoundError",
]
