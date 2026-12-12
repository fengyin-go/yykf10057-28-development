"""转办凭据（承办归属与转交权限）。

调度任务原先只记录执行节点（claim），没有办理移交、校验承办归属的入口。本模块引入：

* 校验任务按「行」承办：每行有唯一当前承办节点，节点凭据（回执 token）核对通过才允许
  提交校验依据或确认采用结论；
* 转办凭据：主管批准后由接收节点受理，凭据生效后未取得新资格的节点不能再确认剩余校验；
  原承办节点保留对已落原件的只读权限，且任何已确认（采用）的结论不可改动；
* 两种移交口径：
    - retain_rows  保留转办前已正式受理的行由原承办人办完，仅移交其余未决事项；
    - all_pending  把尚待采纳的整行连同剩余事项整体交给接收节点；
  两种口径下，转办前已经生效（已采用）的行始终保留原核验者，不随移交改变；
* 每一行最终只能有一份被采用的校验结论，结论记录实际采纳的核验节点；
* 复核凭据：主管可对指定行临时委派第三名质控员，凭据只对该行有效，撤回后原签收与
  已完成复核意见全部保留。

每个接口都是一次独立的 SQLite 事务（BEGIN IMMEDIATE），与投递队列保持一致的持久化方式。
"""
from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/transfer", tags=["转办凭据"])

# 移交口径：保留已受理行 / 整行移交全部未决
SCOPE_RETAIN = "retain_rows"
SCOPE_ALL = "all_pending"
VALID_SCOPES = (SCOPE_RETAIN, SCOPE_ALL)

# 转办凭据状态：待受理 → 已生效；主管可在受理前驳回，或在生效后撤回
HANDOFF_STATES = ("待受理", "已生效", "已驳回", "已撤回")
# 复核凭据状态：待签收 → 已签收；主管可随时撤回，意见与签收记录保留
REVIEW_STATES = ("待签收", "已签收", "已撤回")


# --------------------------------------------------------------------------- #
# 接口契约
# --------------------------------------------------------------------------- #
class CreateTask(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    owner: str = Field(min_length=1, max_length=100, pattern=r"\S")
    rows: list[int] = Field(min_length=1)
    supervisor: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Credential(BaseModel):
    """节点持有的凭据：建任务回执、转办凭据或复核凭据。"""
    token: str = Field(min_length=1, max_length=100)
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")


class HandoffRequest(BaseModel):
    task_id: int = Field(ge=1)
    supervisor: str = Field(min_length=1, max_length=100, pattern=r"\S")
    from_node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    to_node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    scope: str = Field(pattern=f"^({'|'.join(VALID_SCOPES)})$")


class HandoffAcceptance(BaseModel):
    handoff_id: int = Field(ge=1)
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")


class HandoffDecision(BaseModel):
    handoff_id: int = Field(ge=1)
    supervisor: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Evidence(BaseModel):
    task_id: int = Field(ge=1)
    row_no: int = Field(ge=1)
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    token: str = Field(min_length=1, max_length=100)
    reason: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Adoption(BaseModel):
    task_id: int = Field(ge=1)
    row_no: int = Field(ge=1)
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    token: str = Field(min_length=1, max_length=100)
    conclusion: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class ReviewRequest(BaseModel):
    task_id: int = Field(ge=1)
    row_no: int = Field(ge=1)
    supervisor: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reviewer: str = Field(min_length=1, max_length=100, pattern=r"\S")


class ReviewAcceptance(BaseModel):
    review_id: int = Field(ge=1)
    reviewer: str = Field(min_length=1, max_length=100, pattern=r"\S")


class ReviewOpinion(BaseModel):
    review_id: int = Field(ge=1)
    reviewer: str = Field(min_length=1, max_length=100, pattern=r"\S")
    token: str = Field(min_length=1, max_length=100)
    opinion: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class ReviewDecision(BaseModel):
    review_id: int = Field(ge=1)
    supervisor: str = Field(min_length=1, max_length=100, pattern=r"\S")


# --------------------------------------------------------------------------- #
# 持久化
# --------------------------------------------------------------------------- #
@contextmanager
def database():
    path = Path(os.environ.get("TRANSFER_DB", "runtime/transfer.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id INTEGER PRIMARY KEY,
                    reference TEXT UNIQUE NOT NULL,
                    owner TEXT NOT NULL,
                    supervisor TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS task_rows (
                    id INTEGER PRIMARY KEY,
                    task_id INTEGER NOT NULL REFERENCES tasks(id),
                    row_no INTEGER NOT NULL,
                    owner_node TEXT NOT NULL,
                    adopted INTEGER NOT NULL DEFAULT 0,
                    adopted_by TEXT,
                    adopted_handoff_id INTEGER,
                    adopted_at REAL,
                    conclusion TEXT,
                    UNIQUE(task_id, row_no)
                );
                CREATE TABLE IF NOT EXISTS receipts (
                    token TEXT PRIMARY KEY,
                    task_id INTEGER NOT NULL REFERENCES tasks(id),
                    node TEXT NOT NULL,
                    kind TEXT NOT NULL,           -- owner / handoff / review
                    ref_id INTEGER,               -- 转办或复核凭据 id
                    row_no INTEGER,               -- 复核凭据限定单行；其余为 NULL
                    revoked INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS handoffs (
                    id INTEGER PRIMARY KEY,
                    task_id INTEGER NOT NULL REFERENCES tasks(id),
                    supervisor TEXT NOT NULL,
                    from_node TEXT NOT NULL,
                    to_node TEXT NOT NULL,
                    scope TEXT NOT NULL,
                    state TEXT NOT NULL,
                    token TEXT,
                    created_at REAL NOT NULL,
                    accepted_at REAL
                );
                CREATE TABLE IF NOT EXISTS submissions (
                    id INTEGER PRIMARY KEY,
                    task_id INTEGER NOT NULL REFERENCES tasks(id),
                    row_no INTEGER NOT NULL,
                    node TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    via_token TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reviews (
                    id INTEGER PRIMARY KEY,
                    task_id INTEGER NOT NULL REFERENCES tasks(id),
                    row_no INTEGER NOT NULL,
                    supervisor TEXT NOT NULL,
                    reviewer TEXT NOT NULL,
                    state TEXT NOT NULL,
                    token TEXT,
                    created_at REAL NOT NULL,
                    accepted_at REAL
                );
                CREATE TABLE IF NOT EXISTS review_opinions (
                    id INTEGER PRIMARY KEY,
                    review_id INTEGER NOT NULL REFERENCES reviews(id),
                    reviewer TEXT NOT NULL,
                    opinion TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 只读装配
# --------------------------------------------------------------------------- #
def _get_task(conn, task_id):
    row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
    if row is None:
        raise HTTPException(404, f"校验任务 {task_id} 不存在")
    return row


def _get_row(conn, task_id: int, row_no: int):
    row = conn.execute(
        "SELECT * FROM task_rows WHERE task_id=? AND row_no=?", (task_id, row_no)
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"任务 {task_id} 第 {row_no} 行不存在")
    return row


def _active_review_scope(conn, node: str) -> set[tuple[int, int]]:
    """该节点持有的、仍在有效期内的复核凭据所覆盖的 (任务, 行)。"""
    return {
        (r["task_id"], r["row_no"])
        for r in conn.execute(
            "SELECT rv.task_id, rv.row_no FROM reviews rv "
            "JOIN receipts rc ON rc.ref_id=rv.id AND rc.kind='review' "
            "WHERE rv.reviewer=? AND rv.state='已签收' AND rc.revoked=0",
            (node,),
        )
    }


def _is_authorized(conn, task_id: int, row_no: int, node: str) -> tuple[bool, str]:
    """核对节点对某一行是否具备承办/确认资格。

    复核凭据只用于提交复核意见，不授予承办资格，因此这里只认该行当前承办节点
    （含转办生效后的新承办人）；质控员不能凭复核单替承办节点改动任何行。
    """
    row = _get_row(conn, task_id, row_no)
    if row["owner_node"] == node:
        return True, "承办资格"
    if (task_id, row_no) in _active_review_scope(conn, node):
        return False, "仅持有该行复核凭据，复核意见不能替代承办确认"
    return False, "未取得该行的承办资格"


def _check_credential(conn, task_id: int, node: str, token: str, row_no: int | None):
    """报告提交方必须凭转办/承办凭据核对资格：校验 token 归属、有效性与适用范围。"""
    rc = conn.execute("SELECT * FROM receipts WHERE token=?", (token,)).fetchone()
    if rc is None:
        raise HTTPException(401, "凭据不存在，请使用任务回执或转办/复核凭据")
    if rc["node"] != node:
        raise HTTPException(403, "凭据不属于该节点")
    if rc["task_id"] != task_id:
        raise HTTPException(403, "凭据不属于该任务")
    if rc["revoked"]:
        raise HTTPException(403, "凭据已撤回，不能再据此办理校验")
    if rc["kind"] == "handoff":
        hf = conn.execute("SELECT * FROM handoffs WHERE id=?", (rc["ref_id"],)).fetchone()
        if hf is None or hf["state"] != "已生效":
            raise HTTPException(403, "转办凭据尚未受理生效，不能据此提交")
    elif rc["kind"] == "review":
        if rc["row_no"] != row_no:
            raise HTTPException(403, "复核凭据只对指定行有效")
        rv = conn.execute("SELECT * FROM reviews WHERE id=?", (rc["ref_id"],)).fetchone()
        if rv is None or rv["state"] != "已签收":
            raise HTTPException(403, "复核凭据尚未签收或已失效")


def _row_view(conn, row) -> dict:
    submissions = [
        dict(r)
        for r in conn.execute(
            "SELECT id,node,reason,via_token,created_at FROM submissions "
            "WHERE task_id=? AND row_no=? ORDER BY id",
            (row["task_id"], row["row_no"]),
        )
    ]
    return dict(
        row_no=row["row_no"],
        owner_node=row["owner_node"],
        adopted=bool(row["adopted"]),
        adopted_by=row["adopted_by"],
        adopted_handoff_id=row["adopted_handoff_id"],
        adopted_at=row["adopted_at"],
        conclusion=row["conclusion"],
        submissions=submissions,
    )


def _handoff_view(conn, hf) -> dict:
    covered = [
        r["row_no"]
        for r in conn.execute(
            "SELECT * FROM task_rows WHERE task_id=? ORDER BY row_no", (hf["task_id"],)
        )
        if _handoff_covers(conn, hf, r)
    ]
    return dict(
        id=hf["id"],
        task_id=hf["task_id"],
        supervisor=hf["supervisor"],
        from_node=hf["from_node"],
        to_node=hf["to_node"],
        scope=hf["scope"],
        state=hf["state"],
        token=hf["token"],
        covered_rows=covered,
        created_at=hf["created_at"],
        accepted_at=hf["accepted_at"],
    )


def _handoff_covers(conn, hf, row) -> bool:
    """一张转办凭据实际覆盖哪些行：已采用的行永不移交。"""
    if row["adopted"]:
        return False
    if hf["scope"] == SCOPE_ALL:
        return True
    # retain_rows：仅保留转办前已正式受理（已上传依据）的行给原承办人
    accepted = conn.execute(
        "SELECT 1 FROM submissions WHERE task_id=? AND row_no=? AND node=? LIMIT 1",
        (hf["task_id"], row["row_no"], hf["from_node"]),
    ).fetchone()
    return accepted is None


# --------------------------------------------------------------------------- #
# 任务与承办回执
# --------------------------------------------------------------------------- #
@router.post("/tasks")
def create_task(item: CreateTask):
    """登记校验任务并逐行落承办归属，返回原承办节点的任务回执（只读/办理凭据）。"""
    now = time.time()
    with database() as conn:
        if conn.execute(
            "SELECT 1 FROM tasks WHERE reference=?", (item.reference,)
        ).fetchone():
            raise HTTPException(409, f"任务编号 {item.reference} 已存在")
        if len(set(item.rows)) != len(item.rows):
            raise HTTPException(422, "行号不能重复")
        cur = conn.execute(
            "INSERT INTO tasks(reference,owner,supervisor,created_at) VALUES (?,?,?,?)",
            (item.reference, item.owner, item.supervisor, now),
        )
        task_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO task_rows(task_id,row_no,owner_node) VALUES (?,?,?)",
            [(task_id, row_no, item.owner) for row_no in sorted(item.rows)],
        )
        token = uuid4().hex
        conn.execute(
            "INSERT INTO receipts(token,task_id,node,kind,created_at) VALUES (?,?,?,?,?)",
            (token, task_id, item.owner, "owner", now),
        )
        return dict(
            task_id=task_id,
            reference=item.reference,
            owner=item.owner,
            supervisor=item.supervisor,
            receipt=dict(token=token, node=item.owner, kind="owner"),
            rows=sorted(item.rows),
        )


@router.get("/tasks/{task_id}")
def get_task(task_id: int):
    """任务详情：逐行承办归属、已采用结论与全部已落原件（供只读查阅）。"""
    with database() as conn:
        task = _get_task(conn, task_id)
        rows = [
            _row_view(conn, r)
            for r in conn.execute(
                "SELECT * FROM task_rows WHERE task_id=? ORDER BY row_no", (task_id,)
            )
        ]
        handoffs = [
            _handoff_view(conn, hf)
            for hf in conn.execute(
                "SELECT * FROM handoffs WHERE task_id=? ORDER BY id", (task_id,)
            )
        ]
        return dict(
            id=task["id"],
            reference=task["reference"],
            owner=task["owner"],
            supervisor=task["supervisor"],
            rows=rows,
            handoffs=handoffs,
        )


# --------------------------------------------------------------------------- #
# 转办凭据
# --------------------------------------------------------------------------- #
@router.post("/handoffs")
def request_handoff(item: HandoffRequest):
    """主管批准一张转办凭据：说明承办归属（from→to）与转交权限范围。"""
    now = time.time()
    with database() as conn:
        task = _get_task(conn, item.task_id)
        if task["supervisor"] != item.supervisor:
            raise HTTPException(403, "只有班组主管能批准转办凭据")
        if item.from_node == item.to_node:
            raise HTTPException(422, "转交节点不能与原承办节点相同")
        # 原承办人必须仍承办至少一行；已全部移交的任务不能重复开单
        owns = conn.execute(
            "SELECT 1 FROM task_rows WHERE task_id=? AND owner_node=? LIMIT 1",
            (item.task_id, item.from_node),
        ).fetchone()
        if owns is None:
            raise HTTPException(409, "原承办节点名下已无可转交的行")
        cur = conn.execute(
            "INSERT INTO handoffs(task_id,supervisor,from_node,to_node,scope,state,created_at)"
            " VALUES (?,?,?,?,?,?,?)",
            (item.task_id, item.supervisor, item.from_node, item.to_node,
             item.scope, "待受理", now),
        )
        return _handoff_view(
            conn, conn.execute("SELECT * FROM handoffs WHERE id=?", (cur.lastrowid,)).fetchone()
        )


@router.post("/handoffs/{handoff_id}/accept")
def accept_handoff(handoff_id: int, item: HandoffAcceptance):
    """接收节点受理转办：凭据生效，按口径交割未决行的承办资格。

    提交与移交同时发生时，以受理时刻的实际状态交割：已采用的行保留原核验者；
    retain_rows 口径下原承办人已上传依据的行保留，其余整体交给接收节点。
    """
    now = time.time()
    with database() as conn:
        hf = conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
        if hf is None:
            raise HTTPException(404, f"转办凭据 {handoff_id} 不存在")
        if item.handoff_id != handoff_id:
            raise HTTPException(422, "受理凭据与路径不一致")
        if hf["to_node"] != item.node:
            raise HTTPException(403, "只有凭据指定的接收节点能受理")
        if hf["state"] == "已生效":
            # 幂等受理：归属已在首次受理时交割，直接返回原凭据与原覆盖范围
            return dict(
                handoff=_handoff_view(conn, hf),
                receipt=dict(token=hf["token"], node=hf["to_node"], kind="handoff"),
                transferred_rows=_handoff_view(conn, hf)["covered_rows"],
            )
        if hf["state"] != "待受理":
            raise HTTPException(409, f"凭据处于「{hf['state']}」，不能受理")
        token = uuid4().hex
        conn.execute(
            "UPDATE handoffs SET state='已生效', token=?, accepted_at=? WHERE id=?",
            (token, now, handoff_id),
        )
        conn.execute(
            "INSERT INTO receipts(token,task_id,node,kind,ref_id,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (token, hf["task_id"], hf["to_node"], "handoff", handoff_id, now),
        )
        moved = []
        for row in conn.execute(
            "SELECT * FROM task_rows WHERE task_id=? ORDER BY row_no", (hf["task_id"],)
        ):
            if _handoff_covers(conn, hf, row):
                conn.execute(
                    "UPDATE task_rows SET owner_node=? WHERE id=?",
                    (hf["to_node"], row["id"]),
                )
                moved.append(row["row_no"])
        # 原承办回执不删除：转办后其转为对已落原件的只读凭据，办理资格在提交/确认处拦截
        return dict(
            handoff=_handoff_view(
                conn, conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
            ),
            receipt=dict(token=token, node=hf["to_node"], kind="handoff"),
            transferred_rows=moved,
        )


@router.post("/handoffs/{handoff_id}/reject")
def reject_handoff(handoff_id: int, item: HandoffDecision):
    """主管在受理前驳回转办凭据，承办归属不变。"""
    with database() as conn:
        hf = conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
        if hf is None:
            raise HTTPException(404, f"转办凭据 {handoff_id} 不存在")
        if hf["supervisor"] != item.supervisor:
            raise HTTPException(403, "只有班组主管能驳回转办凭据")
        if hf["state"] != "待受理":
            raise HTTPException(409, f"凭据处于「{hf['state']}」，不能驳回")
        conn.execute("UPDATE handoffs SET state='已驳回' WHERE id=?", (handoff_id,))
        return _handoff_view(
            conn, conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
        )


@router.post("/handoffs/{handoff_id}/revoke")
def revoke_handoff(handoff_id: int, item: HandoffDecision):
    """主管撤回已生效的转办凭据：凭据失效，已采用结论与已落原件保留，行归属不追溯改写。"""
    with database() as conn:
        hf = conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
        if hf is None:
            raise HTTPException(404, f"转办凭据 {handoff_id} 不存在")
        if hf["supervisor"] != item.supervisor:
            raise HTTPException(403, "只有班组主管能撤回转办凭据")
        if hf["state"] != "已生效":
            raise HTTPException(409, f"凭据处于「{hf['state']}」，不能撤回")
        conn.execute("UPDATE handoffs SET state='已撤回' WHERE id=?", (handoff_id,))
        conn.execute(
            "UPDATE receipts SET revoked=1 WHERE kind='handoff' AND ref_id=?", (handoff_id,)
        )
        return _handoff_view(
            conn, conn.execute("SELECT * FROM handoffs WHERE id=?", (handoff_id,)).fetchone()
        )


# --------------------------------------------------------------------------- #
# 校验依据提交与结论确认
# --------------------------------------------------------------------------- #
@router.post("/evidence")
def submit_evidence(item: Evidence):
    """节点凭有效凭据提交某行的失败依据/校验原件。

    未取得该行资格的节点（含转办后未获新资格的原承办人）一律拒绝；重复发送同一依据
    按幂等处理，返回原提交记录。
    """
    now = time.time()
    with database() as conn:
        _get_task(conn, item.task_id)
        row = _get_row(conn, item.task_id, item.row_no)
        if row["adopted"]:
            raise HTTPException(
                409,
                f"第 {item.row_no} 行结论已由 {row['adopted_by']} 确认，原件只读不能改动",
            )
        _check_credential(conn, item.task_id, item.node, item.token, item.row_no)
        authorized, reason = _is_authorized(conn, item.task_id, item.row_no, item.node)
        if not authorized:
            raise HTTPException(403, reason)
        existing = conn.execute(
            "SELECT * FROM submissions WHERE task_id=? AND row_no=? AND node=? AND reason=?",
            (item.task_id, item.row_no, item.node, item.reason),
        ).fetchone()
        if existing is not None:
            return dict(
                submission_id=existing["id"],
                idempotent=True,
                row_no=item.row_no,
                node=item.node,
                message="相同依据已提交，返回原回执",
            )
        cur = conn.execute(
            "INSERT INTO submissions(task_id,row_no,node,reason,via_token,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (item.task_id, item.row_no, item.node, item.reason, item.token, now),
        )
        return dict(
            submission_id=cur.lastrowid,
            idempotent=False,
            row_no=item.row_no,
            node=item.node,
            message="校验依据已受理",
        )


@router.post("/adoptions")
def adopt_conclusion(item: Adoption):
    """确认采用某行的校验结论。每行只能有一份被采用的结论，且不可改动。

    结论记录实际采纳的核验节点；提交与移交同时发生时，以确认时刻该节点持有的实际
    权限为准。
    """
    now = time.time()
    with database() as conn:
        _get_task(conn, item.task_id)
        row = _get_row(conn, item.task_id, item.row_no)
        _check_credential(conn, item.task_id, item.node, item.token, item.row_no)
        if row["adopted"]:
            raise HTTPException(
                409,
                f"第 {item.row_no} 行已由 {row['adopted_by']} 确认采用结论，不能改动",
            )
        authorized, reason = _is_authorized(conn, item.task_id, item.row_no, item.node)
        if not authorized:
            raise HTTPException(403, reason)
        # 确认采纳时必须有可采纳的校验依据
        evidence_rows = conn.execute(
            "SELECT id FROM submissions WHERE task_id=? AND row_no=?",
            (item.task_id, item.row_no),
        ).fetchall()
        if not evidence_rows:
            raise HTTPException(409, "该行尚无校验依据，不能确认结论")
        # 记录结论是凭哪张实际授权的凭据采纳的：转办凭据取其单据 id，原承办回执为 None
        receipt = conn.execute(
            "SELECT kind, ref_id FROM receipts WHERE token=?", (item.token,)
        ).fetchone()
        handoff_id = receipt["ref_id"] if receipt["kind"] == "handoff" else None
        conn.execute(
            "UPDATE task_rows SET adopted=1, adopted_by=?, adopted_handoff_id=?,"
            " adopted_at=?, conclusion=? WHERE id=?",
            (item.node, handoff_id, now, item.conclusion, row["id"]),
        )
        return dict(
            task_id=item.task_id,
            row_no=item.row_no,
            adopted_by=item.node,
            adopted_handoff_id=handoff_id,
            conclusion=item.conclusion,
            message="校验结论已采用",
        )


# --------------------------------------------------------------------------- #
# 复核凭据（临时、单行）
# --------------------------------------------------------------------------- #
@router.post("/reviews")
def issue_review(item: ReviewRequest):
    """主管临时委派质控员对指定行复核，凭据只对该行有效。"""
    now = time.time()
    with database() as conn:
        task = _get_task(conn, item.task_id)
        if task["supervisor"] != item.supervisor:
            raise HTTPException(403, "只有班组主管能批准复核单")
        row = _get_row(conn, item.task_id, item.row_no)
        if row["owner_node"] == item.reviewer:
            raise HTTPException(422, "复核员不能是该行承办节点，须由第三名质控员复查")
        cur = conn.execute(
            "INSERT INTO reviews(task_id,row_no,supervisor,reviewer,state,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (item.task_id, item.row_no, item.supervisor, item.reviewer, "待签收", now),
        )
        review_id = cur.lastrowid
        return dict(
            review_id=review_id,
            task_id=item.task_id,
            row_no=item.row_no,
            reviewer=item.reviewer,
            state="待签收",
        )


@router.post("/reviews/{review_id}/accept")
def accept_review(review_id: int, item: ReviewAcceptance):
    """质控员签收复核单，取得只覆盖该行的复核凭据。"""
    now = time.time()
    with database() as conn:
        rv = conn.execute("SELECT * FROM reviews WHERE id=?", (review_id,)).fetchone()
        if rv is None:
            raise HTTPException(404, f"复核单 {review_id} 不存在")
        if item.review_id != review_id:
            raise HTTPException(422, "签收单据与路径不一致")
        if rv["reviewer"] != item.reviewer:
            raise HTTPException(403, "只有单据指定的质控员能签收")
        if rv["state"] == "已签收":
            return dict(
                review_id=review_id,
                token=rv["token"],
                state=rv["state"],
                idempotent=True,
            )
        if rv["state"] != "待签收":
            raise HTTPException(409, f"复核单处于「{rv['state']}」，不能签收")
        token = uuid4().hex
        conn.execute(
            "UPDATE reviews SET state='已签收', token=?, accepted_at=? WHERE id=?",
            (token, now, review_id),
        )
        conn.execute(
            "INSERT INTO receipts(token,task_id,node,kind,ref_id,row_no,created_at)"
            " VALUES (?,?,?,?,?,?,?)",
            (token, rv["task_id"], rv["reviewer"], "review", review_id, rv["row_no"], now),
        )
        return dict(review_id=review_id, token=token, state="已签收", idempotent=False)


@router.post("/reviews/{review_id}/opinions")
def submit_review_opinion(review_id: int, item: ReviewOpinion):
    """质控员持复核凭据提交复核意见；凭据只对该行有效，不能替承办节点改其他行。"""
    now = time.time()
    with database() as conn:
        rv = conn.execute("SELECT * FROM reviews WHERE id=?", (review_id,)).fetchone()
        if rv is None:
            raise HTTPException(404, f"复核单 {review_id} 不存在")
        if item.review_id != review_id:
            raise HTTPException(422, "意见单据与路径不一致")
        if rv["reviewer"] != item.reviewer:
            raise HTTPException(403, "只有单据指定的质控员能提交意见")
        rc = conn.execute(
            "SELECT * FROM receipts WHERE token=? AND kind='review'", (item.token,)
        ).fetchone()
        if rc is None or rc["node"] != item.reviewer or rc["ref_id"] != review_id:
            raise HTTPException(403, "复核凭据无效或不属于该质控员")
        if rc["revoked"] or rv["state"] != "已签收":
            raise HTTPException(403, "复核权限已撤回，不能再提交意见；原签收与意见保留")
        cur = conn.execute(
            "INSERT INTO review_opinions(review_id,reviewer,opinion,created_at)"
            " VALUES (?,?,?,?)",
            (review_id, item.reviewer, item.opinion, now),
        )
        return dict(
            opinion_id=cur.lastrowid,
            review_id=review_id,
            row_no=rv["row_no"],
            reviewer=item.reviewer,
            opinion=item.opinion,
            message="复核意见已记录",
        )


@router.post("/reviews/{review_id}/revoke")
def revoke_review(review_id: int, item: ReviewDecision):
    """主管撤回复核权限：凭据失效，原签收记录与已完成意见全部保留。"""
    with database() as conn:
        rv = conn.execute("SELECT * FROM reviews WHERE id=?", (review_id,)).fetchone()
        if rv is None:
            raise HTTPException(404, f"复核单 {review_id} 不存在")
        if rv["supervisor"] != item.supervisor:
            raise HTTPException(403, "只有班组主管能撤回复核权限")
        if rv["state"] == "已撤回":
            raise HTTPException(409, "复核权限已撤回")
        conn.execute("UPDATE reviews SET state='已撤回' WHERE id=?", (review_id,))
        conn.execute(
            "UPDATE receipts SET revoked=1 WHERE kind='review' AND ref_id=?", (review_id,)
        )
        opinions = [
            dict(r)
            for r in conn.execute(
                "SELECT id,reviewer,opinion,created_at FROM review_opinions"
                " WHERE review_id=? ORDER BY id",
                (review_id,),
            )
        ]
        return dict(
            review_id=review_id,
            state="已撤回",
            retained_signoff=True,
            retained_opinions=opinions,
        )


@router.get("/reviews/{review_id}")
def get_review(review_id: int):
    """复核单详情：签收状态与全部意见，撤回后仍可只读查阅。"""
    with database() as conn:
        rv = conn.execute("SELECT * FROM reviews WHERE id=?", (review_id,)).fetchone()
        if rv is None:
            raise HTTPException(404, f"复核单 {review_id} 不存在")
        opinions = [
            dict(r)
            for r in conn.execute(
                "SELECT id,reviewer,opinion,created_at FROM review_opinions"
                " WHERE review_id=? ORDER BY id",
                (review_id,),
            )
        ]
        return dict(
            id=rv["id"],
            task_id=rv["task_id"],
            row_no=rv["row_no"],
            supervisor=rv["supervisor"],
            reviewer=rv["reviewer"],
            state=rv["state"],
            accepted_at=rv["accepted_at"],
            opinions=opinions,
        )


# --------------------------------------------------------------------------- #
# 资格核对（报告提交方据此确认有资格的节点）
# --------------------------------------------------------------------------- #
@router.get("/nodes/{node}/authority")
def node_authority(node: str, task_id: int | None = None):
    """报告提交方用转办凭据核对节点资格：返回其当前承办行、有效复核范围与所持凭据。"""
    with database() as conn:
        owned = [
            dict(task_id=r["task_id"], row_no=r["row_no"], basis="承办资格")
            for r in conn.execute(
                "SELECT task_id,row_no FROM task_rows WHERE owner_node=? ORDER BY task_id,row_no",
                (node,),
            )
            if task_id is None or r["task_id"] == task_id
        ]
        review_rows = [
            dict(task_id=r["task_id"], row_no=r["row_no"], basis="复核资格",
                 review_id=r["id"])
            for r in conn.execute(
                "SELECT rv.id,rv.task_id,rv.row_no FROM reviews rv "
                "JOIN receipts rc ON rc.ref_id=rv.id AND rc.kind='review' "
                "WHERE rv.reviewer=? AND rv.state='已签收' AND rc.revoked=0"
                " ORDER BY rv.task_id,rv.row_no",
                (node,),
            )
            if task_id is None or r["task_id"] == task_id
        ]
        receipts = [
            dict(token=r["token"], task_id=r["task_id"], kind=r["kind"],
                 ref_id=r["ref_id"], row_no=r["row_no"], revoked=bool(r["revoked"]))
            for r in conn.execute(
                "SELECT * FROM receipts WHERE node=? ORDER BY created_at", (node,)
            )
            if task_id is None or r["task_id"] == task_id
        ]
        return dict(
            node=node,
            authorized_rows=owned + review_rows,
            receipts=receipts,
        )
