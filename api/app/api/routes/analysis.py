"""ETLA Analysis 智能问数路由（REST + 线程安全实时 SSE 流式，ETLA P0/P1/P2）。"""

from __future__ import annotations

import json
import queue
import threading
import uuid
from collections.abc import Iterator
from typing import Any

from fastapi import APIRouter, status
from fastapi.responses import StreamingResponse
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from app.api.deps import CurrentUser, DbSession, require_project_member
from app.api.routes.datasources import authorized_datasource
from app.core.errors import ResourceNotFound
from app.models.analysis import AnalysisQuery, AnalysisSession
from app.models.datasource import Datasource
from app.models.identity import Membership, User
from app.schemas.analysis import (
    AnalysisQueryOut,
    AnalysisSessionOut,
    CreateAnalysisSessionRequest,
    RunAnalysisQueryRequest,
)
from app.services.analysis import runtime as analysis_runtime
from app.services.analysis.engine import run_analysis_query
from app.services.analysis.runtime import (
    create_worker_session_factory,
    require_valid_profile,
    revalidate_analysis_context,
)
from app.services.credentials import get_credential_service
from app.services.datasource import ConnectionSpec, build_engine
from app.services.llm import get_llm_client

router = APIRouter(prefix="/analysis", tags=["analysis"])

# 保持模块级兼容别名（供既有测试 monkeypatch 或调用）
_require_valid_profile = require_valid_profile
_revalidate_analysis_context = revalidate_analysis_context


def _authorized_session(
    db: Session, session_id: uuid.UUID, user: User
) -> tuple[AnalysisSession, Membership]:
    session = db.get(AnalysisSession, session_id)
    if session is None:
        raise ResourceNotFound("分析会话不存在")
    return session, require_project_member(session.project_id, user, db)


def open_readonly_engine(datasource: Datasource) -> Engine:
    """按独立只读凭据构造只读查询引擎（委托 runtime 并保留路由级可测入口）。"""
    # 若测试对本模块上的 get_credential_service / build_engine 做了 monkeypatch，优先透传
    if (
        get_credential_service is not analysis_runtime.get_credential_service
        or build_engine is not analysis_runtime.build_engine
    ):
        from app.core.errors import PermissionDenied

        if not datasource.readonly_credential_ref:
            raise PermissionDenied(
                "数据源未配置独立只读数据库账号（readonly_credential），拒绝执行只读分析查询"
            )
        if (
            datasource.credential_fingerprint
            and datasource.readonly_credential_fingerprint
            and datasource.credential_fingerprint == datasource.readonly_credential_fingerprint
        ):
            raise PermissionDenied(
                "Analysis 独立只读账号凭据不得与数据源主凭据相同，请配置专用只读账号"
            )
        secret = get_credential_service().resolve(datasource.readonly_credential_ref)
        if not str(secret.get("username") or "").strip():
            raise PermissionDenied("独立只读账号凭据缺少 username，拒绝执行只读分析查询")
        return build_engine(
            ConnectionSpec(type=datasource.type, config=datasource.config or {}, secret=secret)
        )
    return analysis_runtime.open_readonly_engine(datasource)


@router.post(
    "/sessions", response_model=AnalysisSessionOut, status_code=status.HTTP_201_CREATED
)
def create_session(
    payload: CreateAnalysisSessionRequest, user: CurrentUser, db: DbSession
) -> AnalysisSession:
    require_project_member(payload.project_id, user, db)
    datasource, _ = authorized_datasource(db, payload.datasource_id, user)
    if datasource.project_id != payload.project_id:
        raise ResourceNotFound("数据源不属于当前项目")

    profile = require_valid_profile(db, datasource.id)

    session = AnalysisSession(
        project_id=payload.project_id,
        datasource_id=payload.datasource_id,
        profile_id=profile.id,
        created_by=user.id,
        title=payload.title.strip(),
    )
    db.add(session)
    db.commit()
    db.refresh(session)
    return session


@router.get("/sessions", response_model=list[AnalysisSessionOut])
def list_sessions(
    project_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> list[AnalysisSession]:
    require_project_member(project_id, user, db)
    stmt = (
        select(AnalysisSession)
        .where(AnalysisSession.project_id == project_id)
        .order_by(AnalysisSession.created_at.desc())
        .limit(50)
    )
    return list(db.scalars(stmt))


@router.get("/sessions/{session_id}/queries", response_model=list[AnalysisQueryOut])
def list_session_queries(
    session_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> list[AnalysisQuery]:
    session, _ = _authorized_session(db, session_id, user)
    stmt = (
        select(AnalysisQuery)
        .where(AnalysisQuery.session_id == session.id)
        .order_by(AnalysisQuery.created_at.asc())
        .limit(100)
    )
    return list(db.scalars(stmt))


@router.get("/queries/{query_id}", response_model=AnalysisQueryOut)
def get_query(query_id: uuid.UUID, user: CurrentUser, db: DbSession) -> AnalysisQuery:
    record = db.get(AnalysisQuery, query_id)
    if record is None:
        raise ResourceNotFound("分析查询记录不存在")
    require_project_member(record.project_id, user, db)
    return record


@router.post("/sessions/{session_id}/query", response_model=AnalysisQueryOut)
def execute_query(
    session_id: uuid.UUID,
    payload: RunAnalysisQueryRequest,
    user: CurrentUser,
    db: DbSession,
) -> AnalysisQuery:
    session, _ = _authorized_session(db, session_id, user)
    datasource, endpoint = revalidate_analysis_context(db, session, user)
    dw_engine = open_readonly_engine(datasource)
    try:
        return run_analysis_query(
            db,
            session=session,
            question=payload.question,
            endpoint=endpoint,
            dw_engine=dw_engine,
            llm=get_llm_client(),
            actor=f"user:{user.id}",
            user_id=user.id,
        )
    finally:
        dw_engine.dispose()


@router.post("/sessions/{session_id}/query/stream")
def execute_query_stream(
    session_id: uuid.UUID,
    payload: RunAnalysisQueryRequest,
    user: CurrentUser,
    db: DbSession,
) -> StreamingResponse:
    """线程安全实时 SSE 流式问数接口。

    主线程完成鉴权、Profile 版本校验与只读引擎装配后，仅将纯值 ID 传入后台线程；
    后台线程独立创建并关闭自己的 SQLAlchemy Session（绝不跨线程共享请求 Session）。
    """
    session, _ = _authorized_session(db, session_id, user)
    datasource, endpoint = revalidate_analysis_context(db, session, user)
    dw_engine = open_readonly_engine(datasource)
    llm = get_llm_client()

    # 仅捕获纯值与线程安全工厂，绝不向后台线程传递请求级 db 或 ORM 实例
    target_session_id = session.id
    actor = f"user:{user.id}"
    user_id = user.id
    question = payload.question
    worker_session_factory = create_worker_session_factory(db)

    def _event_stream() -> Iterator[str]:
        q: queue.Queue[str | None] = queue.Queue()
        disconnected = threading.Event()

        def _push(event: str, data: dict[str, Any]) -> None:
            if disconnected.is_set():
                return
            q.put(
                f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"
            )

        def _worker() -> None:
            worker_db: Session | None = None
            try:
                worker_db = worker_session_factory()
                worker_session = worker_db.get(AnalysisSession, target_session_id)
                if worker_session is None:
                    _push("error", {"message": "分析会话不存在或已删除"})
                    return
                record = run_analysis_query(
                    worker_db,
                    session=worker_session,
                    question=question,
                    endpoint=endpoint,
                    dw_engine=dw_engine,
                    llm=llm,
                    actor=actor,
                    user_id=user_id,
                    on_stage=_push,
                )
                out = AnalysisQueryOut.model_validate(record).model_dump(mode="json")
                _push("result", out)
            except Exception as exc:  # noqa: BLE001
                _push("error", {"message": str(exc)})
            finally:
                if worker_db is not None:
                    worker_db.close()
                dw_engine.dispose()
                q.put(None)

        thread = threading.Thread(target=_worker, daemon=True)
        thread.start()
        try:
            while True:
                frame = q.get()
                if frame is None:
                    break
                yield frame
        finally:
            disconnected.set()
            thread.join(timeout=5.0)

    return StreamingResponse(
        _event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
