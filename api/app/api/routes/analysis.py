"""ETLA Analysis 智能问数路由（REST + 真实实时 SSE 流式，ETLA P0/P2）。"""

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
from app.api.routes.pipelines import build_endpoint_from_profile
from app.core.errors import PermissionDenied, ResourceConflict, ResourceNotFound
from app.models.analysis import AnalysisQuery, AnalysisSession
from app.models.datasource import Datasource, MetadataProfile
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
from app.services.endpoint_context import EndpointContext
from app.services.llm import get_llm_client

router = APIRouter(prefix="/analysis", tags=["analysis"])


def _latest_profile(db: Session, datasource_id: uuid.UUID) -> MetadataProfile | None:
    return db.scalar(
        select(MetadataProfile)
        .where(MetadataProfile.datasource_id == datasource_id)
        .order_by(MetadataProfile.sampled_at.desc(), MetadataProfile.created_at.desc())
        .limit(1)
    )


def _extract_profile_tables(profile: MetadataProfile | None) -> list[str]:
    if profile is None:
        return []
    raw_tables = (profile.schema_json or {}).get("tables") or []
    return [
        str(t.get("name") or "").strip()
        for t in raw_tables
        if isinstance(t, dict) and str(t.get("name") or "").strip()
    ]


def _require_valid_profile(db: Session, datasource_id: uuid.UUID) -> MetadataProfile:
    """要求数据源存在至少包含 1 张授权表的有效 MetadataProfile。"""
    profile = _latest_profile(db, datasource_id)
    if profile is None or not _extract_profile_tables(profile):
        raise ResourceConflict(
            "该数据源尚未完成有效的元数据探查（MetadataProfile 或授权表为空），无法进行只读分析"
        )
    return profile


def _authorized_session(
    db: Session, session_id: uuid.UUID, user: User
) -> tuple[AnalysisSession, Membership]:
    session = db.get(AnalysisSession, session_id)
    if session is None:
        raise ResourceNotFound("分析会话不存在")
    return session, require_project_member(session.project_id, user, db)


def _revalidate_analysis_context(
    db: Session, session: AnalysisSession, user: User
) -> tuple[Datasource, EndpointContext]:
    """查询执行前重新验证项目权限、数据源归属、Profile 版本与表授权范围。"""
    require_project_member(session.project_id, user, db)
    datasource, _ = authorized_datasource(db, session.datasource_id, user)
    if datasource.project_id != session.project_id:
        raise ResourceNotFound("数据源不属于当前项目")

    latest = _require_valid_profile(db, datasource.id)
    if session.profile_id is None:
        raise ResourceConflict("当前分析会话未绑定有效 MetadataProfile，请重新创建分析会话")

    bound = db.get(MetadataProfile, session.profile_id)
    if bound is None or bound.datasource_id != datasource.id:
        raise ResourceConflict("分析会话绑定的 MetadataProfile 已失效，请重新创建分析会话")

    if latest.id != bound.id:
        raise ResourceConflict(
            "数据源 MetadataProfile 版本已更新，为保证表授权与敏感分级一致，"
            "请基于最新 Profile 重新创建分析会话"
        )

    endpoint = build_endpoint_from_profile(db, bound.id, user)
    if not [t for t in endpoint.table_names if t and t.strip()]:
        raise ResourceConflict("当前 MetadataProfile 授权表白名单为空，拒绝执行分析查询")

    return datasource, endpoint


def open_readonly_engine(datasource: Datasource) -> Engine:
    """强制按独立只读账号凭据构造只读查询引擎（fail-closed）。

    不依赖应用层 SELECT 校验保障只读：未配置 ``readonly_credential_ref``，
    或只读凭据与主写凭据指纹完全一致时，一律拒绝打开查询引擎。
    """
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

    profile = _require_valid_profile(db, datasource.id)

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
    datasource, endpoint = _revalidate_analysis_context(db, session, user)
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
    """标准实时 SSE 流式问数接口（严格使用 ``\\n\\n`` 分隔帧，按阶段实时推送）。"""
    session, _ = _authorized_session(db, session_id, user)
    datasource, endpoint = _revalidate_analysis_context(db, session, user)
    dw_engine = open_readonly_engine(datasource)
    llm = get_llm_client()
    actor = f"user:{user.id}"
    user_id = user.id

    def _event_stream() -> Iterator[str]:
        q: queue.Queue[str | None] = queue.Queue()

        def _push(event: str, data: dict[str, Any]) -> None:
            q.put(
                f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"
            )

        def _worker() -> None:
            try:
                record = run_analysis_query(
                    db,
                    session=session,
                    question=payload.question,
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
                dw_engine.dispose()
                q.put(None)

        thread = threading.Thread(target=_worker, daemon=True)
        thread.start()
        while True:
            frame = q.get()
            if frame is None:
                break
            yield frame
        thread.join(timeout=1.0)

    return StreamingResponse(
        _event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
