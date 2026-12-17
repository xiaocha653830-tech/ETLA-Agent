"""ETLA Unified Orchestrator 统一调度路由（ETLA P1）。"""

from __future__ import annotations

import uuid

from fastapi import APIRouter, status
from sqlalchemy import select

from app.api.deps import CurrentUser, DbSession, require_project_member
from app.core.errors import ResourceConflict, ResourceNotFound
from app.models.etla_task import EtlaTask, EtlaTaskStatus
from app.schemas.orchestrator import (
    ClassifyIntentOut,
    ClassifyIntentRequest,
    ConfirmHybridMigrationRequest,
    CreateEtlaTaskRequest,
    CreateHybridFromAnalysisRequest,
    EtlaTaskOut,
    ReconcileHybridTaskRequest,
)
from app.services.etla_orchestrator import (
    advance_hybrid_after_approval,
    classify_etla_intent,
    confirm_hybrid_migration,
    create_and_dispatch_task,
    create_hybrid_task_from_analysis,
    reconcile_hybrid_task,
)

router = APIRouter(prefix="/orchestrator", tags=["orchestrator"])


def _authorized_task(db: DbSession, task_id: uuid.UUID, user: CurrentUser) -> EtlaTask:
    task = db.get(EtlaTask, task_id)
    if task is None:
        raise ResourceNotFound("编排任务不存在")
    require_project_member(task.project_id, user, db)
    return task


@router.post("/classify", response_model=ClassifyIntentOut)
def classify_intent(payload: ClassifyIntentRequest, user: CurrentUser) -> ClassifyIntentOut:
    _ = user
    decision = classify_etla_intent(payload.prompt)
    return ClassifyIntentOut(
        intent=decision.intent,
        reason=decision.reason,
        suggested_route=decision.suggested_route,
    )


@router.post("/tasks", response_model=EtlaTaskOut, status_code=status.HTTP_201_CREATED)
def create_task(
    payload: CreateEtlaTaskRequest, user: CurrentUser, db: DbSession
) -> EtlaTask:
    """统一业务调度入口：支持 analysis / migration / hybrid / auto。"""
    return create_and_dispatch_task(db, payload=payload, user=user)


@router.post(
    "/tasks/from-analysis",
    response_model=EtlaTaskOut,
    status_code=status.HTTP_201_CREATED,
)
def create_task_from_analysis(
    payload: CreateHybridFromAnalysisRequest, user: CurrentUser, db: DbSession
) -> EtlaTask:
    """复用已有成功的 AnalysisQuery 创建 Hybrid 任务（不重跑分析）。"""
    return create_hybrid_task_from_analysis(db, payload=payload, user=user)


@router.get("/tasks", response_model=list[EtlaTaskOut])
def list_tasks(
    project_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> list[EtlaTask]:
    require_project_member(project_id, user, db)
    stmt = (
        select(EtlaTask)
        .where(EtlaTask.project_id == project_id)
        .order_by(EtlaTask.created_at.desc())
        .limit(50)
    )
    return list(db.scalars(stmt))


@router.get("/tasks/{task_id}", response_model=EtlaTaskOut)
def get_task(task_id: uuid.UUID, user: CurrentUser, db: DbSession) -> EtlaTask:
    return _authorized_task(db, task_id, user)


@router.post("/tasks/{task_id}/confirm-migration", response_model=EtlaTaskOut)
def confirm_migration(
    task_id: uuid.UUID,
    payload: ConfirmHybridMigrationRequest,
    user: CurrentUser,
    db: DbSession,
) -> EtlaTask:
    """Hybrid 阶段 2：用户确认或修改迁移需求后，调度 ETL Engine 生成迁移 Plan。"""
    task = _authorized_task(db, task_id, user)
    return confirm_hybrid_migration(db, task=task, payload=payload, user=user)


@router.post("/tasks/{task_id}/reconcile", response_model=EtlaTaskOut)
def reconcile_task(
    task_id: uuid.UUID,
    payload: ReconcileHybridTaskRequest,
    user: CurrentUser,
    db: DbSession,
) -> EtlaTask:
    """Hybrid 阶段 3：受管迁移完成后，用 Analysis Engine 对 Target 做只读核验与对账。"""
    task = _authorized_task(db, task_id, user)
    return reconcile_hybrid_task(db, task=task, payload=payload, user=user)


@router.post("/tasks/{task_id}/retry", response_model=EtlaTaskOut)
def retry_task(task_id: uuid.UUID, user: CurrentUser, db: DbSession) -> EtlaTask:
    """从失败阶段恢复执行，严格复用前置 Analysis 与 ExecutionRun 校验，绝不绕过状态门禁。"""
    task = _authorized_task(db, task_id, user)
    if task.status is not EtlaTaskStatus.FAILED:
        raise ResourceConflict(f"任务当前状态为 {task.status.value}，仅失败任务支持恢复重试")

    if task.resolved_intent == "hybrid" and task.execution_run_id is not None:
        return reconcile_hybrid_task(
            db,
            task=task,
            payload=ReconcileHybridTaskRequest(execution_run_id=task.execution_run_id),
            user=user,
        )
    if (
        task.resolved_intent == "hybrid"
        and task.preparation_id is not None
        and task.execution_run_id is None
    ):
        updated = advance_hybrid_after_approval(
            db, preparation_id=task.preparation_id, actor_user_id=user.id
        )
        if updated is not None:
            return updated
    if task.resolved_intent == "hybrid" and task.pipeline_run_id is not None:
        return reconcile_hybrid_task(
            db,
            task=task,
            payload=ReconcileHybridTaskRequest(execution_run_id=task.execution_run_id),
            user=user,
        )
    if task.resolved_intent == "hybrid" and task.pre_analysis_query_id is not None:
        return confirm_hybrid_migration(
            db,
            task=task,
            payload=ConfirmHybridMigrationRequest(requirement=task.confirmed_requirement),
            user=user,
        )
    raise ResourceConflict("任务在初始阶段失败，请重新发起编排任务")
