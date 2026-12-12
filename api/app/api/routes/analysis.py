"""ETLA Analysis 智能问数路由（REST + 标准 SSE 流式，ETLA P2）。"""

import json
import uuid
from collections.abc import Iterator
from typing import Any

from fastapi import APIRouter, status
from fastapi.responses import StreamingResponse
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from app.api.deps import CurrentUser, DbSession, require_project_member
from app.api.routes.datasources import authorized_datasource
from app.api.routes.pipelines import build_endpoint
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
from app.services.analysis.engine import run_analysis_query
from app.services.credentials import get_credential_service
from app.services.datasource import ConnectionSpec, build_engine
from app.services.llm import get_llm_client

router = APIRouter(prefix="/analysis", tags=["analysis"])


def _authorized_session(
    db: Session, session_id: uuid.UUID, user: User
) -> tuple[AnalysisSession, Membership]:
    session = db.get(AnalysisSession, session_id)
    if session is None:
        raise ResourceNotFound("分析会话不存在")
    return session, require_project_member(session.project_id, user, db)


def open_readonly_engine(datasource: Datasource) -> Engine:
    """按受管凭据构造只读查询引擎；测试可通过 monkeypatch 替换为内存 SQLite 引擎。"""
    secret: dict[str, str] = {}
    if datasource.credential_ref:
        secret = get_credential_service().resolve(datasource.credential_ref)
    return build_engine(
        ConnectionSpec(type=datasource.type, config=datasource.config or {}, secret=secret)
    )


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

    session = AnalysisSession(
        project_id=payload.project_id,
        datasource_id=payload.datasource_id,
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
    datasource, _ = authorized_datasource(db, session.datasource_id, user)
    endpoint = build_endpoint(db, datasource.id, user)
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
    """标准 SSE 流式问数接口（严格使用 ``\\n\\n`` 分隔帧，修复 Data-Agent ``/n/n`` 缺陷）。"""
    session, _ = _authorized_session(db, session_id, user)
    datasource, _ = authorized_datasource(db, session.datasource_id, user)
    endpoint = build_endpoint(db, datasource.id, user)

    def _event_stream() -> Iterator[str]:
        frames: list[str] = []

        def _on_stage(stage: str, data: dict[str, Any]) -> None:
            frames.append(
                f"event: {stage}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"
            )

        dw_engine = open_readonly_engine(datasource)
        try:
            record = run_analysis_query(
                db,
                session=session,
                question=payload.question,
                endpoint=endpoint,
                dw_engine=dw_engine,
                llm=get_llm_client(),
                actor=f"user:{user.id}",
                user_id=user.id,
                on_stage=_on_stage,
            )
            yield from frames
            out = AnalysisQueryOut.model_validate(record).model_dump(mode="json")
            yield f"event: result\ndata: {json.dumps(out, ensure_ascii=False, default=str)}\n\n"
        finally:
            dw_engine.dispose()

    return StreamingResponse(_event_stream(), media_type="text/event-stream")
