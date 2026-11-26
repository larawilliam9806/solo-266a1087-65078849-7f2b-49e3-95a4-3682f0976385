from __future__ import annotations

import json
import urllib.parse
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .config import Settings
from .inspection import InspectionNotFoundError, InspectionService
from .storage import (
    BackupNotFoundError,
    BackupStore,
    InsufficientCapacityError,
    StorageSaveError,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = BackupStore(
        data_dir=settings.data_dir,
        capacity_bytes=settings.capacity_bytes,
        chunk_size=settings.chunk_size,
    )
    inspections: InspectionService = store.inspection_service()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await store.startup()
        app.state.store = store
        app.state.inspections = inspections
        try:
            yield
        finally:
            await inspections.shutdown()

    app = FastAPI(
        title="单机组份仓",
        version="1.1.0",
        description=(
            "内容寻址、定长分块、去重存储的备份仓库。容量按不同块总字节数计，"
            "不足时按入仓顺序淘汰最早备份；支持块巡检（长度 + SHA-256 核对、"
            "坏块摘要与含坏块/块均完好/未检完状态）。"
        ),
        lifespan=lifespan,
    )
    app.state.store = store
    app.state.inspections = inspections

    @app.exception_handler(InsufficientCapacityError)
    async def _capacity_handler(_: Request, exc: InsufficientCapacityError) -> JSONResponse:
        return JSONResponse(
            status_code=507,
            content={"detail": "insufficient_storage", "message": str(exc)},
        )

    @app.exception_handler(BackupNotFoundError)
    async def _not_found_handler(_: Request, exc: BackupNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"detail": "backup_not_found", "backup_id": str(exc).split()[-1]},
        )

    @app.exception_handler(InspectionNotFoundError)
    async def _inspection_not_found_handler(
        _: Request, exc: InspectionNotFoundError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={
                "detail": "inspection_not_found",
                "inspection_id": str(exc),
            },
        )

    @app.exception_handler(StorageSaveError)
    async def _save_handler(_: Request, exc: StorageSaveError) -> JSONResponse:
        return JSONResponse(
            status_code=500,
            content={"detail": "backup_save_failed", "message": str(exc)},
        )

    @app.get("/", include_in_schema=False)
    async def root_index() -> dict:
        return {
            "service": "backup-store",
            "version": "1.1.0",
            "endpoints": {
                "health": "GET /health",
                "storage": "GET /storage",
                "backups": "GET/POST /backups",
                "inspections": "POST /inspections, GET /inspections, "
                "GET /inspections/{id}",
            },
        }

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok", **store.stats()}

    @app.get("/storage")
    async def storage_info() -> dict:
        return store.stats()

    @app.get("/backups")
    async def list_backups() -> dict:
        return {"backups": store.list_backups()}

    @app.get("/backups/{backup_id}")
    async def get_backup(backup_id: str) -> dict:
        return store.get_backup(backup_id).to_dict()

    @app.post("/backups", status_code=201)
    async def upload_backup(request: Request, filename: str | None = None) -> dict:
        async def stream() -> AsyncIterator[bytes]:
            async for chunk in request.stream():
                yield chunk

        result = await store.save_backup(stream(), filename=filename)
        return result

    @app.get("/backups/{backup_id}/download")
    async def download_backup(backup_id: str) -> StreamingResponse:
        record, pinned = await store.open_restore(backup_id)

        async def generator() -> AsyncIterator[bytes]:
            try:
                for digest, _ in record.blocks:
                    yield await store.read_block(digest)
            finally:
                await store.close_restore(pinned)

        headers = {}
        if record.filename:
            quoted = urllib.parse.quote(record.filename)
            headers["Content-Disposition"] = (
                f"attachment; filename*=UTF-8''{quoted}"
            )
        return StreamingResponse(
            generator(),
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(record.size),
                "X-Backup-Id": record.id,
                **headers,
            },
        )

    # ------------------------------------------------- per-backup inspection
    @app.post("/backups/{backup_id}/inspect", status_code=200)
    async def inspect_one_backup(backup_id: str, request: Request) -> dict:
        record = store.get_backup(backup_id)
        body = await _json_body(request)
        wait = _should_wait(request, body, default=True)
        run = await inspections.start_run(
            wait=wait, trigger="backup", records=[record]
        )
        payload = await inspections.single_backup_payload(record, run)
        if not wait:
            return JSONResponse(status_code=202, content=payload)
        return payload

    @app.get("/backups/{backup_id}/inspection")
    async def backup_inspection(backup_id: str) -> dict:
        record = store.get_backup(backup_id)
        run = await inspections.start_run(
            wait=True, trigger="backup", records=[record]
        )
        return await inspections.single_backup_payload(record, run)

    @app.get("/backups/{backup_id}/report")
    async def backup_report_alias(backup_id: str) -> dict:
        return await backup_inspection(backup_id)

    # ------------------------------------------------- inspection collection
    def _requested_scope(request: Request, body: dict) -> list[str] | None:
        qp = request.query_params
        raw: list[str] = []
        for key in ("backup_id", "backup_ids", "id", "ids", "backup"):
            if key in body and body[key]:
                value = body[key]
                if isinstance(value, list):
                    raw.extend(str(v) for v in value)
                else:
                    raw.append(str(value))
            if qp.get(key):
                raw.extend(p for p in qp.get(key, "").split(",") if p)
        return raw or None

    async def create_inspection_endpoint(
        request: Request, vocab: str = "inspection"
    ):
        body = await _json_body(request)
        wait = _should_wait(request, body, default=True)
        scope = _requested_scope(request, body)
        records = None
        if scope:
            records = [store.get_backup(bid) for bid in scope]
        run = await inspections.start_run(
            wait=wait, trigger="http", records=records
        )
        only_ids = [r.id for r in records] if records is not None else None
        if not wait:
            payload = await inspections.run_report(
                run.id, vocab, only_ids=only_ids
            )
            return JSONResponse(status_code=202, content=payload)
        return await inspections.run_report(
            run.id, vocab, only_ids=only_ids
        )

    async def list_inspections_endpoint(vocab: str = "inspection") -> dict:
        return await inspections.list_payload(vocab)

    async def latest_inspection_endpoint(vocab: str = "inspection") -> dict:
        run = inspections.latest_run()
        if run is None:
            raise InspectionNotFoundError("latest")
        return await inspections.run_report(run.id, vocab)

    async def get_inspection_endpoint(
        run_id: str, vocab: str = "inspection"
    ) -> dict:
        return await inspections.run_report(run_id, vocab)

    async def run_inspection_now_endpoint(
        request: Request, vocab: str = "inspection"
    ) -> dict:
        # Synchronous "run now" action used by /inspect, /scrub, /verify ...
        return await create_inspection_endpoint(request, vocab)

    # Primary REST resource.
    app.add_api_route(
        "/inspections",
        create_inspection_endpoint,
        methods=["POST"],
        status_code=201,
        summary="启动一轮巡检",
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections",
        list_inspections_endpoint,
        methods=["GET"],
        summary="列出巡检轮次",
        tags=["inspections"],
    )

    # Static paths must be registered before the {run_id} route.
    app.add_api_route(
        "/inspections/latest",
        latest_inspection_endpoint,
        methods=["GET"],
        summary="最近一轮巡检报告",
        tags=["inspections"],
    )

    async def _inspections_run_now(request: Request) -> dict:
        return await run_inspection_now_endpoint(request, "inspection")

    app.add_api_route(
        "/inspections/run",
        _inspections_run_now,
        methods=["POST", "GET"],
        status_code=200,
        summary="同步执行一轮巡检并返回报告",
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections/start",
        create_inspection_endpoint,
        methods=["POST"],
        status_code=201,
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections/sync",
        _inspections_run_now,
        methods=["POST", "GET"],
        status_code=200,
        tags=["inspections"],
    )

    async def _get_inspection(run_id: str) -> dict:
        if run_id in {"latest", "current", "last", "newest"}:
            run = inspections.latest_run()
            if run is None:
                raise InspectionNotFoundError(run_id)
            run_id = run.id
        return await get_inspection_endpoint(run_id, "inspection")

    app.add_api_route(
        "/inspections/{run_id}",
        _get_inspection,
        methods=["GET"],
        summary="获取某轮巡检报告",
        tags=["inspections"],
    )

    async def _get_inspection_report(run_id: str) -> dict:
        return await get_inspection_endpoint(run_id, "inspection")

    app.add_api_route(
        "/inspections/{run_id}/report",
        _get_inspection_report,
        methods=["GET", "POST"],
        summary="获取/生成某轮巡检报告",
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections/{run_id}/results",
        _get_inspection_report,
        methods=["GET", "POST"],
        tags=["inspections"],
    )

    async def _get_inspection_status(run_id: str) -> dict:
        run = inspections.get_run(run_id)
        return run.metadata_dict("inspection")

    app.add_api_route(
        "/inspections/{run_id}/status",
        _get_inspection_status,
        methods=["GET"],
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections/{run_id}/state",
        _get_inspection_status,
        methods=["GET"],
        include_in_schema=False,
        tags=["inspections"],
    )

    async def _current_inspection() -> dict:
        run = inspections.latest_run()
        if run is None:
            raise InspectionNotFoundError("current")
        return await inspections.run_report(run.id)

    app.add_api_route(
        "/inspections/current",
        _current_inspection,
        methods=["GET"],
        tags=["inspections"],
    )
    app.add_api_route(
        "/inspections/create",
        _inspections_run_now,
        methods=["POST"],
        status_code=200,
        include_in_schema=False,
        tags=["inspections"],
    )

    # ------------------------------------------------------- naming aliases
    # Every alias speaks the same semantics with a status vocabulary tuned to
    # its metaphor; the canonical payload always carries all alias fields too.
    alias_families = [
        # (plural collection, singular action, vocab)
        ("/scrubs", "/scrub", "scrub"),
        ("/verifications", "/verify", "verify"),
        ("/checks", "/check", "check"),
        ("/audits", "/audit", "noun"),
        ("/patrols", "/patrol", "inspection"),
        ("/integrity-checks", "/integrity", "check"),
        ("/validations", "/validate", "verify"),
        ("/block-checks", None, "check"),
        ("/reports", None, "inspection"),
    ]

    for collection, action, vocab in alias_families:
        async def _create_alias(request: Request, _vocab: str = vocab):
            return await create_inspection_endpoint(request, _vocab)

        async def _list_alias(_vocab: str = vocab):
            return await list_inspections_endpoint(_vocab)

        async def _latest_alias(_vocab: str = vocab):
            return await latest_inspection_endpoint(_vocab)

        async def _item_alias(run_id: str, _vocab: str = vocab):
            return await get_inspection_endpoint(run_id, _vocab)

        async def _run_alias(request: Request, _vocab: str = vocab):
            return await run_inspection_now_endpoint(request, _vocab)

        _create_alias.__name__ = f"create_{collection.strip('/')}"
        _list_alias.__name__ = f"list_{collection.strip('/')}"
        _latest_alias.__name__ = f"latest_{collection.strip('/')}"
        _item_alias.__name__ = f"item_{collection.strip('/')}"
        _run_alias.__name__ = f"run_{collection.strip('/')}"

        app.add_api_route(
            collection, _list_alias, methods=["GET"], tags=["inspections"]
        )
        app.add_api_route(
            collection, _create_alias, methods=["POST"],
            status_code=201, tags=["inspections"],
        )
        app.add_api_route(
            f"{collection}/latest", _latest_alias,
            methods=["GET"], tags=["inspections"],
        )
        app.add_api_route(
            f"{collection}/{{run_id}}", _item_alias,
            methods=["GET"], tags=["inspections"],
        )
        app.add_api_route(
            f"{collection}/{{run_id}}/report", _item_alias,
            methods=["GET"], tags=["inspections"],
        )

        if action is not None and action != collection:
            app.add_api_route(
                action, _run_alias, methods=["POST", "GET"],
                status_code=200, tags=["inspections"],
            )
            app.add_api_route(
                f"{action}/latest", _latest_alias,
                methods=["GET"], tags=["inspections"],
            )
            app.add_api_route(
                f"{action}/{{run_id}}", _item_alias,
                methods=["GET"], tags=["inspections"],
            )

    # Singular /inspection(...) aliases.
    async def _singleton_get() -> dict:
        run = inspections.latest_run()
        if run is None:
            raise InspectionNotFoundError("latest")
        return await inspections.run_report(run.id)

    async def _inspect_now(request: Request):
        return await create_inspection_endpoint(request, "inspection")

    app.add_api_route(
        "/inspect", _inspect_now, methods=["POST", "GET"],
        status_code=200, summary="同步巡检（动作别名）", tags=["inspections"],
    )
    app.add_api_route(
        "/inspection", _singleton_get, methods=["GET"], tags=["inspections"]
    )

    async def _singleton_create(request: Request):
        return await create_inspection_endpoint(request, "inspection")

    app.add_api_route(
        "/inspection", _singleton_create, methods=["POST"],
        status_code=201, tags=["inspections"],
    )
    app.add_api_route(
        "/inspection/latest", latest_inspection_endpoint,
        methods=["GET"], tags=["inspections"],
    )

    async def _singleton_run(request: Request):
        return await create_inspection_endpoint(request, "inspection")

    app.add_api_route(
        "/inspection/run", _singleton_run,
        methods=["POST", "GET"], status_code=200, tags=["inspections"],
    )
    app.add_api_route(
        "/inspection/{run_id}", _get_inspection,
        methods=["GET"], tags=["inspections"],
    )

    # /reports/{id} is registered by the family loop already; add /report.
    app.add_api_route(
        "/report/latest", latest_inspection_endpoint,
        methods=["GET"], tags=["inspections"],
    )
    app.add_api_route(
        "/report/{run_id}", _get_inspection_report,
        methods=["GET"], tags=["inspections"],
    )

    # ------------------------------------------ /api and /api/v1 style aliases
    for prefix in ("/api", "/api/v1"):
        app.add_api_route(
            f"{prefix}/inspections", create_inspection_endpoint,
            methods=["POST"], status_code=201,
            include_in_schema=False, tags=["inspections"],
        )

        async def _api_list(request: Request):
            return await list_inspections_endpoint("inspection")

        app.add_api_route(
            f"{prefix}/inspections", _api_list,
            methods=["GET"], include_in_schema=False, tags=["inspections"],
        )
        app.add_api_route(
            f"{prefix}/inspections/latest", latest_inspection_endpoint,
            methods=["GET"], include_in_schema=False, tags=["inspections"],
        )
        app.add_api_route(
            f"{prefix}/inspections/{{run_id}}", _get_inspection,
            methods=["GET"], include_in_schema=False, tags=["inspections"],
        )
        app.add_api_route(
            f"{prefix}/inspections/{{run_id}}/report",
            _get_inspection_report,
            methods=["GET"], include_in_schema=False, tags=["inspections"],
        )
        app.add_api_route(
            f"{prefix}/inspect", _inspect_now,
            methods=["POST", "GET"], status_code=200,
            include_in_schema=False, tags=["inspections"],
        )

    # Global "inspect all" nested under the backups resource.  These static
    # GET routes must precede GET /backups/{backup_id} in match order.
    app.add_api_route(
        "/backups/inspect", _inspect_now,
        methods=["POST", "GET"], status_code=200,
        include_in_schema=False, tags=["inspections"],
    )
    app.add_api_route(
        "/backups/verify", _inspect_now,
        methods=["POST", "GET"], status_code=200,
        include_in_schema=False, tags=["inspections"],
    )
    app.add_api_route(
        "/backups/inspections", _inspect_now,
        methods=["POST", "GET"], status_code=200,
        include_in_schema=False, tags=["inspections"],
    )
    for static_path in (
        "/backups/inspect",
        "/backups/verify",
        "/backups/inspections",
    ):
        for route in list(app.router.routes):
            if getattr(route, "path", None) == static_path:
                app.router.routes.remove(route)
                app.router.routes.insert(0, route)

    # Storage-namespaced action aliases.
    for storage_action in (
        "/storage/inspect",
        "/storage/inspection",
        "/storage/scrub",
        "/storage/verify",
    ):
        app.add_api_route(
            storage_action,
            _inspect_now,
            methods=["POST", "GET"],
            status_code=200,
            include_in_schema=False,
            tags=["inspections"],
        )

    return app


def _is_truthy(value: str | None) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "on", "y", "t"}


async def _json_body(request: Request) -> dict:
    try:
        raw = await request.body()
        if not raw:
            return {}
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _should_wait(request: Request, body: dict, default: bool = True) -> bool:
    qp = request.query_params
    for key in ("background", "async", "nowait", "detach"):
        if qp.get(key) is not None and _is_truthy(qp.get(key)):
            return False
        if body.get(key):
            return False
    if qp.get("wait") is not None:
        return _is_truthy(qp.get("wait"))
    if "wait" in body:
        return bool(body["wait"])
    if qp.get("sync") is not None:
        return _is_truthy(qp.get("sync"))
    if "sync" in body:
        return bool(body["sync"])
    return default


app = create_app()
