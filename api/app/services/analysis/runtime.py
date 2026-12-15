"""ETLA Analysis 运行时上下文校验、独立只读引擎装配与线程安全 Session 工厂。

从路由层下沉至此，供 ``routes/analysis.py`` 与 ``services/etla_orchestrator.py`` 共同复用，
消除 Service 反向依赖 API Route 的分层倒置。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

from sqlalchemy import Engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.api.deps import require_project_member
from app.core.errors import PermissionDenied, ResourceConflict, ResourceNotFound
from app.db.session import SessionLocal
from app.models.analysis import AnalysisSession
from app.models.datasource import Datasource, MetadataProfile
from app.models.identity import User
from app.services.credentials import get_credential_service
from app.services.datasource import ConnectionSpec, build_engine
from app.services.endpoint_context import EndpointContext


def latest_profile(db: Session, datasource_id: uuid.UUID) -> MetadataProfile | None:
    return db.scalar(
        select(MetadataProfile)
        .where(MetadataProfile.datasource_id == datasource_id)
        .order_by(MetadataProfile.sampled_at.desc(), MetadataProfile.created_at.desc())
        .limit(1)
    )


def extract_profile_tables(profile: MetadataProfile | None) -> list[str]:
    if profile is None:
        return []
    raw_tables = (profile.schema_json or {}).get("tables") or []
    return [
        str(t.get("name") or "").strip()
        for t in raw_tables
        if isinstance(t, dict) and str(t.get("name") or "").strip()
    ]


def require_valid_profile(db: Session, datasource_id: uuid.UUID) -> MetadataProfile:
    """要求数据源存在至少包含 1 张授权表的有效 MetadataProfile。"""
    profile = latest_profile(db, datasource_id)
    if profile is None or not extract_profile_tables(profile):
        raise ResourceConflict(
            "该数据源尚未完成有效的元数据探查（MetadataProfile 或授权表为空），无法进行只读分析"
        )
    return profile


def build_endpoint_for_profile(
    datasource: Datasource, profile: MetadataProfile | None
) -> EndpointContext:
    tables = ((profile.schema_json or {}).get("tables") or []) if profile else []
    return EndpointContext(
        datasource_id=str(datasource.id),
        name=datasource.name,
        type=datasource.type.value,
        config=datasource.config or {},
        tables=tables,
        profile_id=str(profile.id) if profile else None,
    )


def revalidate_analysis_context(
    db: Session, session: AnalysisSession, user: User
) -> tuple[Datasource, EndpointContext]:
    """查询执行前重新验证项目权限、数据源归属、Profile 版本与表授权范围。"""
    require_project_member(session.project_id, user, db)
    datasource = db.get(Datasource, session.datasource_id)
    if datasource is None:
        raise ResourceNotFound("数据源不存在")
    require_project_member(datasource.project_id, user, db)
    if datasource.project_id != session.project_id:
        raise ResourceNotFound("数据源不属于当前项目")

    latest = require_valid_profile(db, datasource.id)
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

    endpoint = build_endpoint_for_profile(datasource, bound)
    if not [t for t in endpoint.table_names if t and t.strip()]:
        raise ResourceConflict("当前 MetadataProfile 授权表白名单为空，拒绝执行分析查询")

    return datasource, endpoint


def open_readonly_engine(datasource: Datasource) -> Engine:
    """强制按独立只读账号凭据构造只读查询引擎（fail-closed）。"""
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


def create_worker_session_factory(request_db: Session) -> Callable[[], Session]:
    """为 SSE 后台线程构造独立的 SQLAlchemy Session 工厂，严禁跨线程共享请求 Session。

    - 生产环境返回 ``SessionLocal``；
    - 当请求 Session 绑定在非默认引擎（例如测试内存 SQLite）时，基于同一引擎创建全新独立的
      ``sessionmaker``，保证线程隔离且测试可观测。
    """
    req_bind = request_db.get_bind()
    default_bind = SessionLocal.kw.get("bind")
    if req_bind is not None and req_bind is not default_bind:
        return sessionmaker(
            bind=req_bind, autoflush=False, autocommit=False, expire_on_commit=False
        )
    return SessionLocal
