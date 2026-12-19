"""数据源登记、连通性测试与元数据探查（FR-01 ~ FR-07）。

对应 SPEC §6 的 API-01（登记）与 API-02（探查）。

**凭据纪律**：明文凭据只在 ``POST /datasources`` 的请求体里出现一次，
随即被转入凭据服务（FR-03）；此后所有响应只回 ``has_credential`` 与不可逆指纹。
"""

import logging
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.deps import CurrentUser, DbSession, ensure_role, require_project_member
from app.core.config import settings
from app.core.errors import AppError, DatasourceUnreachable, ResourceNotFound
from app.models.datasource import Datasource, DatasourceStatus, MetadataProfile
from app.models.identity import Membership, User, UserRole
from app.schemas.datasource import (
    ConnectionTestOut,
    DatasourceCreate,
    DatasourceOut,
    MetadataProfileOut,
    ReadonlyCredentialUpdate,
)
from app.services.credentials import CredentialService, get_credential_service
from app.services.datasource import (
    ConnectionSpec,
    SqlAlchemyMetadataSource,
    build_engine,
    profile_datasource,
    test_connection,
)
from app.services.semantic import (
    SemanticOverlay,
    get_semantic_runtime,
    resolve_project_tenant_id,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/datasources", tags=["datasources"])

Credentials = Annotated[CredentialService, Depends(get_credential_service)]


# --------------------------------------------------------------------------
# 内部辅助
# --------------------------------------------------------------------------


def authorized_datasource(
    db: Session, datasource_id: uuid.UUID, user: User
) -> tuple[Datasource, Membership]:
    """取数据源并校验租户边界；一次性返回成员关系，避免重复查询。

    公开为 ``authorized_datasource`` 供其他路由（如 M3 生成接口）复用。
    """
    datasource = db.get(Datasource, datasource_id)
    if datasource is None:
        raise ResourceNotFound("数据源不存在")
    membership = require_project_member(datasource.project_id, user, db)
    return datasource, membership


def _connection_spec(datasource: Datasource, credentials: CredentialService) -> ConnectionSpec:
    """组装连接信息 —— 凭据在此刻解析，用完即弃。"""
    secret = credentials.resolve(datasource.credential_ref) if datasource.credential_ref else {}
    return ConnectionSpec(type=datasource.type, config=datasource.config, secret=secret)


# --------------------------------------------------------------------------
# 登记与查询
# --------------------------------------------------------------------------


@router.post("", response_model=DatasourceOut, status_code=status.HTTP_201_CREATED)
def create_datasource(
    payload: DatasourceCreate,
    user: CurrentUser,
    db: DbSession,
    credentials: Credentials,
) -> Datasource:
    """登记数据源（API-01）。仅 MAKER 可登记。"""
    membership = require_project_member(payload.project_id, user, db)
    ensure_role(membership, UserRole.MAKER)

    credential_ref: str | None = None
    fingerprint: str | None = None
    if payload.credential:
        fingerprint = CredentialService.fingerprint(payload.credential)
        credential_ref = credentials.issue_ref(
            payload.credential, name=f"ds-{uuid.uuid4()}"
        )

    readonly_credential_ref: str | None = None
    readonly_fingerprint: str | None = None
    if payload.readonly_credential:
        readonly_fingerprint = CredentialService.fingerprint(payload.readonly_credential)
        readonly_credential_ref = credentials.issue_ref(
            payload.readonly_credential, name=f"ds-ro-{uuid.uuid4()}"
        )

    datasource = Datasource(
        project_id=payload.project_id,
        name=payload.name,
        type=payload.type,
        config=payload.config,
        credential_ref=credential_ref,
        credential_fingerprint=fingerprint,
        readonly_credential_ref=readonly_credential_ref,
        readonly_credential_fingerprint=readonly_fingerprint,
    )
    db.add(datasource)
    db.commit()
    db.refresh(datasource)
    return datasource


@router.get("", response_model=list[DatasourceOut])
def list_datasources(
    project_id: uuid.UUID,
    user: CurrentUser,
    db: DbSession,
) -> list[Datasource]:
    require_project_member(project_id, user, db)
    stmt = (
        select(Datasource)
        .where(Datasource.project_id == project_id)
        .order_by(Datasource.created_at)
    )
    return list(db.scalars(stmt))


@router.get("/{datasource_id}", response_model=DatasourceOut)
def get_datasource(
    datasource_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> Datasource:
    datasource, _ = authorized_datasource(db, datasource_id, user)
    return datasource


@router.put("/{datasource_id}/readonly-credential", response_model=DatasourceOut)
def update_readonly_credential(
    datasource_id: uuid.UUID,
    payload: ReadonlyCredentialUpdate,
    user: CurrentUser,
    db: DbSession,
    credentials: Credentials,
) -> Datasource:
    """配置或轮转数据源的 Analysis 独立只读账号凭据（仅 MAKER 可操作）。"""
    datasource, membership = authorized_datasource(db, datasource_id, user)
    ensure_role(membership, UserRole.MAKER)

    datasource.readonly_credential_fingerprint = CredentialService.fingerprint(
        payload.readonly_credential
    )
    datasource.readonly_credential_ref = credentials.issue_ref(
        payload.readonly_credential, name=f"ds-ro-{uuid.uuid4()}"
    )
    db.commit()
    db.refresh(datasource)
    return datasource


# --------------------------------------------------------------------------
# 连通性测试（FR-04）
# --------------------------------------------------------------------------


@router.post("/{datasource_id}/test", response_model=ConnectionTestOut)
def test_datasource(
    datasource_id: uuid.UUID,
    user: CurrentUser,
    db: DbSession,
    credentials: Credentials,
) -> ConnectionTestOut:
    """安全连通性测试：只执行 ``SELECT 1``，不读取业务数据。"""
    datasource, _ = authorized_datasource(db, datasource_id, user)

    try:
        latency_ms = test_connection(_connection_spec(datasource, credentials))
    except AppError:
        datasource.status = DatasourceStatus.UNREACHABLE
        db.commit()
        raise

    datasource.status = DatasourceStatus.CONNECTED
    db.commit()
    return ConnectionTestOut(ok=True, latency_ms=latency_ms, message="连接成功")


# --------------------------------------------------------------------------
# 元数据探查（API-02 / FR-05、FR-06、FR-07）
# --------------------------------------------------------------------------


@router.post("/{datasource_id}/profile", response_model=MetadataProfileOut)
def profile(
    datasource_id: uuid.UUID,
    user: CurrentUser,
    db: DbSession,
    credentials: Credentials,
    tables_limit: Annotated[int, Query(ge=1, le=200)] = 20,
    sample_size: Annotated[int, Query(ge=1, le=50)] = 5,
) -> MetadataProfile:
    """只读元数据探查 + 敏感分级自动打标。

    ``tables_limit`` / ``sample_size`` 是探查预算 —— 默认值刻意保守，
    避免在生产库上做全量扫描（PRD 第 5 章非功能要求）。
    """
    datasource, membership = authorized_datasource(db, datasource_id, user)
    ensure_role(membership, UserRole.MAKER)

    engine = build_engine(_connection_spec(datasource, credentials))
    try:
        source = SqlAlchemyMetadataSource(engine, schema=datasource.config.get("schema"))
        result = profile_datasource(
            source, tables_limit=tables_limit, sample_size=sample_size
        )
    except AppError:
        raise
    except Exception as exc:  # noqa: BLE001 —— 探查期异常统一收敛为「数据源不可达」
        logger.warning("元数据探查失败 [datasource=%s]：%s", datasource_id, exc)
        raise DatasourceUnreachable(f"元数据探查失败（{exc.__class__.__name__}）") from exc
    finally:
        engine.dispose()

    prev_profile = db.scalar(
        select(MetadataProfile)
        .where(MetadataProfile.datasource_id == datasource.id)
        .order_by(MetadataProfile.sampled_at.desc(), MetadataProfile.created_at.desc())
        .limit(1)
    )

    profile_record = MetadataProfile(
        datasource_id=datasource.id,
        schema_json=result.to_schema_json(),
        sensitivity_tags=result.to_sensitivity_tags(),
        max_level=result.max_level.value,
        tables_scanned=result.table_count,
    )
    db.add(profile_record)
    datasource.status = DatasourceStatus.PROFILED
    db.commit()
    db.refresh(profile_record)

    # 触发 Data Intelligence 语义索引构建 / 增量更新（外部故障时平滑降级）
    if settings.semantic_knowledge_enabled:
        tenant_id = resolve_project_tenant_id(db, datasource.project_id)
        get_semantic_runtime().index_profile(
            tenant_id=tenant_id,
            project_id=datasource.project_id,
            datasource_id=datasource.id,
            datasource_name=datasource.name,
            profile_id=profile_record.id,
            engine=datasource.type.value,
            tables=(profile_record.schema_json or {}).get("tables") or [],
            previous_profile_id=prev_profile.id if prev_profile else None,
        )

    return profile_record


@router.get("/{datasource_id}/profiles", response_model=list[MetadataProfileOut])
def list_profiles(
    datasource_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> list[MetadataProfile]:
    """历史探查留档（FR-07）—— 供审批环节与当前版本对照。"""
    datasource, _ = authorized_datasource(db, datasource_id, user)
    stmt = (
        select(MetadataProfile)
        .where(MetadataProfile.datasource_id == datasource.id)
        .order_by(MetadataProfile.sampled_at.desc())
    )
    return list(db.scalars(stmt))


@router.put("/{datasource_id}/semantic-overlay")
def upsert_semantic_overlay(
    datasource_id: uuid.UUID,
    payload: SemanticOverlay,
    user: CurrentUser,
    db: DbSession,
) -> dict[str, object]:
    """维护数据源业务语义词典并立即对最新 MetadataProfile 执行增量重索引。"""
    datasource, membership = authorized_datasource(db, datasource_id, user)
    ensure_role(membership, UserRole.MAKER)

    runtime = get_semantic_runtime()
    runtime.set_overlay(datasource.project_id, datasource.id, payload)

    latest = db.scalar(
        select(MetadataProfile)
        .where(MetadataProfile.datasource_id == datasource.id)
        .order_by(MetadataProfile.sampled_at.desc(), MetadataProfile.created_at.desc())
        .limit(1)
    )
    summary_dict: dict[str, object] | None = None
    if latest is not None and settings.semantic_knowledge_enabled:
        tenant_id = resolve_project_tenant_id(db, datasource.project_id)
        summary = runtime.index_profile(
            tenant_id=tenant_id,
            project_id=datasource.project_id,
            datasource_id=datasource.id,
            datasource_name=datasource.name,
            profile_id=latest.id,
            engine=datasource.type.value,
            tables=(latest.schema_json or {}).get("tables") or [],
            overlay=payload,
        )
        summary_dict = {
            "profile_id": summary.profile_id,
            "indexed_columns": summary.indexed_columns,
            "indexed_vectors": summary.indexed_vectors,
            "indexed_values": summary.indexed_values,
            "pii_blocked_columns": summary.pii_blocked_columns,
            "degraded": summary.degraded,
        }
    return {
        "datasource_id": str(datasource.id),
        "tables_configured": len(payload.tables),
        "metrics_configured": len(payload.metrics),
        "index_summary": summary_dict,
    }


@router.delete("/{datasource_id}/profiles/{profile_id}/semantic-index")
def delete_profile_semantic_index(
    datasource_id: uuid.UUID,
    profile_id: uuid.UUID,
    user: CurrentUser,
    db: DbSession,
) -> dict[str, object]:
    """按租户/项目/数据源/Profile 四维作用域删除指定版本的语义索引。"""
    datasource, membership = authorized_datasource(db, datasource_id, user)
    ensure_role(membership, UserRole.MAKER)

    tenant_id = resolve_project_tenant_id(db, datasource.project_id)
    del_vec, del_val = get_semantic_runtime().delete_profile_index(
        tenant_id=tenant_id,
        project_id=datasource.project_id,
        datasource_id=datasource.id,
        profile_id=profile_id,
        engine=datasource.type.value,
    )
    return {
        "profile_id": str(profile_id),
        "deleted_vectors": del_vec,
        "deleted_values": del_val,
    }
