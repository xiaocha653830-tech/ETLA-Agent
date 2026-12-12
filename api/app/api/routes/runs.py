"""运行状态查询与受管回滚（API-09 / API-10，FR-29 / FR-30 / FR-38）。

只读接口：前端运行监控页轮询这里拿「跑得怎么样」。

**这里不返回能力令牌**：令牌在 Commit 时随 Outbox 交给执行层，
它是一次性凭据而不是可查询的状态。运行事实里也只留 ``capability_id``。
"""

import uuid

from fastapi import APIRouter, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.deps import CurrentUser, DbSession, ensure_role, require_project_member
from app.core.errors import ResourceNotFound
from app.models.execution import ExecutionRun, ExecutionRunStatus
from app.models.identity import Membership, User, UserRole
from app.schemas.execution import ExecutionRunOut, RollbackResultOut
from app.schemas.recovery import ApplyRecoveryOut, DiagnosisOut
from app.services.execution import request_cancel
from app.services.llm import get_llm_client
from app.services.recovery_agent import apply_recovery_proposal, diagnose_run
from app.services.rollback import rollback_run

router = APIRouter(prefix="/runs", tags=["runs"])


def _authorized_run(
    db: Session, run_id: uuid.UUID, user: User
) -> tuple[ExecutionRun, Membership]:
    run = db.get(ExecutionRun, run_id)
    if run is None:
        raise ResourceNotFound("运行记录不存在")
    return run, require_project_member(run.project_id, user, db)


@router.get("", response_model=list[ExecutionRunOut])
def list_runs(
    project_id: uuid.UUID,
    user: CurrentUser,
    db: DbSession,
    run_status: str | None = Query(default=None, alias="status"),
) -> list[ExecutionRun]:
    require_project_member(project_id, user, db)

    stmt = select(ExecutionRun).where(ExecutionRun.project_id == project_id)
    if run_status:
        stmt = stmt.where(ExecutionRun.status == ExecutionRunStatus(run_status))
    stmt = stmt.order_by(ExecutionRun.created_at.desc()).limit(100)
    return list(db.scalars(stmt))


@router.get("/{run_id}", response_model=ExecutionRunOut)
def get_run(run_id: uuid.UUID, user: CurrentUser, db: DbSession) -> ExecutionRun:
    run, _ = _authorized_run(db, run_id, user)
    return run


@router.post("/{run_id}/cancel", response_model=ExecutionRunOut)
def cancel_run(run_id: uuid.UUID, user: CurrentUser, db: DbSession) -> ExecutionRun:
    """请求取消一次运行（FR-29）。

    **是请求而不是命令**：运行中的作业正在数据面上搬运数据，从控制面强杀会留下
    未知残留。真正的停止由持有租约的 Worker 在安全点上完成，因此这里返回的
    可能仍是 ``running`` 且带着 ``cancel_requested=true``——前端据此展示
    「正在停止」而不是「已停止」。
    """
    run, membership = _authorized_run(db, run_id, user)
    ensure_role(membership, UserRole.OPERATOR)

    return request_cancel(db, run=run, user_id=user.id)


@router.post("/{run_id}/rollback", response_model=RollbackResultOut)
def rollback(
    run_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> RollbackResultOut:
    """API-10：受管回滚，清理未发布的影子表残留（FR-38 / US-11）。

    请求体是空的，这是刻意的：删哪张表由已批准的准备单决定，不由调用方决定。
    本接口能表达的唯一诉求是「把这次运行的残留收拾掉」，而它是否适用、
    具体删什么，都由服务端从冻结版本出发自行判定。

    与取消一样需要 ``OPERATOR`` 以上角色（PRD 第 2 章：系统操作员负责
    「执行任务暂停/取消/回滚」，且**不可修改 Pipeline 内容、不可审批**）。
    """
    run, membership = _authorized_run(db, run_id, user)
    ensure_role(membership, UserRole.OPERATOR)

    return rollback_run(db, run=run, actor=str(user.id))


@router.post("/{run_id}/diagnose", response_model=DiagnosisOut)
def diagnose(run_id: uuid.UUID, user: CurrentUser, db: DbSession) -> DiagnosisOut:
    """AI 故障诊断（v2.0 P2）：只读地归因并产出可审查的恢复提案。

    工程师与操作员都可触发——诊断没有副作用，结论只是一条运行事件。
    """
    run, membership = _authorized_run(db, run_id, user)
    ensure_role(membership, UserRole.MAKER, UserRole.OPERATOR)

    result = diagnose_run(db, run=run, llm=get_llm_client(), actor=str(user.id))
    return DiagnosisOut(
        proposal_id=result.proposal_id,
        run_id=result.run_id,
        proposal=result.proposal,
        patch_gate_report=result.patch_gate_report,
        tool_trace=result.tool_trace,
        warnings=result.warnings,
    )


@router.post(
    "/{run_id}/recovery-proposals/{proposal_id}/apply", response_model=ApplyRecoveryOut
)
def apply_proposal(
    run_id: uuid.UUID, proposal_id: uuid.UUID, user: CurrentUser, db: DbSession
) -> ApplyRecoveryOut:
    """采纳修复提案：生成新的草稿版本，仍须重走冻结与双维审批。

    只允许工程师（MAKER）：生成草稿等于修改 Pipeline 内容，
    PRD 第 2 章明确操作员「不可修改 Pipeline 内容」。
    """
    run, membership = _authorized_run(db, run_id, user)
    ensure_role(membership, UserRole.MAKER)

    result = apply_recovery_proposal(db, run=run, proposal_id=proposal_id, user_id=user.id)
    return ApplyRecoveryOut(
        proposal_id=result.proposal_id,
        version_id=result.version_id,
        version_no=result.version_no,
        parent_version_id=result.parent_version_id,
        gate_report=result.gate_report,
        already_applied=result.already_applied,
    )
