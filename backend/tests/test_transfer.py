"""转办凭据契约测试：承办归属、移交权限、每行唯一结论与单行复核凭据。

覆盖 K41 冲突场景：节点 A 已上传第 1 行失败依据但报告未确认时，主管把未办内容
转交 B；接收答复到达与第 1 行是否真正交割之间存在时间差，随后 B 用原回执/转办
凭据提交、A 重发依据，两种移交口径都要保证每次提交对应实际授权、每行只采用一份
结论、已生效行保留原核验者。
"""
from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.transfer_feature import (
    Adoption,
    CreateTask,
    Evidence,
    HandoffAcceptance,
    HandoffDecision,
    HandoffRequest,
    ReviewAcceptance,
    ReviewDecision,
    ReviewOpinion,
    ReviewRequest,
    SCOPE_ALL,
    SCOPE_RETAIN,
    accept_handoff,
    accept_review,
    adopt_conclusion,
    create_task,
    get_review,
    get_task,
    issue_review,
    node_authority,
    reject_handoff,
    request_handoff,
    revoke_handoff,
    revoke_review,
    submit_evidence,
    submit_review_opinion,
)


class TransferTestBase(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"TRANSFER_DB": str(Path(temp) / "transfer.db")})
        )

    def make_task(self, rows=(1, 2, 3), owner="node-A", supervisor="主管-甲"):
        result = create_task(
            CreateTask(reference="K41", owner=owner, rows=list(rows), supervisor=supervisor)
        )
        return result["task_id"], result["receipt"]["token"]

    def evidence(self, task_id, row_no, node, token, reason="失败原因"):
        return submit_evidence(
            Evidence(task_id=task_id, row_no=row_no, node=node, token=token, reason=reason)
        )

    def adopt(self, task_id, row_no, node, token, conclusion="不合格"):
        return adopt_conclusion(
            Adoption(task_id=task_id, row_no=row_no, node=node, token=token,
                     conclusion=conclusion)
        )

    def handoff(self, task_id, scope, from_node="node-A", to_node="node-B",
                supervisor="主管-甲"):
        return request_handoff(
            HandoffRequest(task_id=task_id, supervisor=supervisor, from_node=from_node,
                           to_node=to_node, scope=scope)
        )


class TaskAndAuthorityTests(TransferTestBase):
    def test_create_task_issues_owner_receipt_and_rows(self):
        result = create_task(
            CreateTask(reference="K41", owner="node-A", rows=[1, 2], supervisor="主管-甲")
        )
        self.assertEqual(result["receipt"]["kind"], "owner")
        self.assertEqual(result["rows"], [1, 2])
        detail = get_task(result["task_id"])
        self.assertEqual([r["row_no"] for r in detail["rows"]], [1, 2])
        self.assertTrue(all(r["owner_node"] == "node-A" for r in detail["rows"]))
        self.assertTrue(all(not r["adopted"] for r in detail["rows"]))

    def test_duplicate_reference_conflicts(self):
        self.make_task()
        with self.assertRaises(HTTPException) as error:
            create_task(CreateTask(reference="K41", owner="node-X", rows=[9],
                                   supervisor="主管-甲"))
        self.assertEqual(error.exception.status_code, 409)

    def test_unknown_row_and_task_are_404(self):
        task_id, token = self.make_task()
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 99, "node-A", token)
        self.assertEqual(error.exception.status_code, 404)
        with self.assertRaises(HTTPException):
            get_task(999)

    def test_credential_must_belong_to_node_and_task(self):
        task_id, token = self.make_task()
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-B", token)
        self.assertEqual(error.exception.status_code, 403)
        task2 = create_task(CreateTask(reference="K42", owner="node-C", rows=[1],
                                       supervisor="主管-甲"))
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-C", task2["receipt"]["token"])
        self.assertEqual(error.exception.status_code, 403)
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-A", "not-a-real-token")
        self.assertEqual(error.exception.status_code, 401)


class K41RetainScopeTests(TransferTestBase):
    """口径一：转办前已正式受理的行由 A 办完，其余未决事项交给 B。"""

    def test_retain_scope_keeps_accepted_row_with_a_and_moves_rest(self):
        task_id, token_a = self.make_task()
        # A 已上传第 1 行失败依据，报告尚未确认
        self.evidence(task_id, 1, "node-A", token_a, reason="第1行失败依据")
        handoff = self.handoff(task_id, SCOPE_RETAIN)
        accepted = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B")
        )
        token_b = accepted["receipt"]["token"]
        # 第 1 行保留给 A，第 2、3 行交割给 B
        self.assertEqual(accepted["transferred_rows"], [2, 3])
        detail = get_task(task_id)
        owners = {r["row_no"]: r["owner_node"] for r in detail["rows"]}
        self.assertEqual(owners, {1: "node-A", 2: "node-B", 3: "node-B"})

        # 未取得新资格的 B 不能确认第 1 行
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-B", token_b)
        self.assertEqual(error.exception.status_code, 403)
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 1, "node-B", token_b)
        self.assertEqual(error.exception.status_code, 403)

        # A 用原回执继续办完第 1 行；重发同一依据幂等
        again = self.evidence(task_id, 1, "node-A", token_a, reason="第1行失败依据")
        self.assertTrue(again["idempotent"])
        adopted = self.adopt(task_id, 1, "node-A", token_a, conclusion="第1行不合格")
        self.assertEqual(adopted["adopted_by"], "node-A")

        # B 持转办凭据确认剩余行
        self.evidence(task_id, 2, "node-B", token_b, reason="第2行依据")
        adopted_b = self.adopt(task_id, 2, "node-B", token_b, conclusion="第2行合格")
        self.assertEqual(adopted_b["adopted_by"], "node-B")
        self.assertEqual(adopted_b["adopted_handoff_id"], handoff["id"])

    def test_each_row_has_single_adopted_conclusion_and_is_frozen(self):
        task_id, token_a = self.make_task(rows=(1,))
        self.evidence(task_id, 1, "node-A", token_a)
        self.adopt(task_id, 1, "node-A", token_a)
        # 已确认结果不能改动（即使是原承办人本人）
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 1, "node-A", token_a, conclusion="想改结论")
        self.assertEqual(error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-A", token_a, reason="再补一份依据")
        self.assertEqual(error.exception.status_code, 409)
        # 已落原件仍可只读查阅
        detail = get_task(task_id)
        row = next(r for r in detail["rows"] if r["row_no"] == 1)
        self.assertEqual(len(row["submissions"]), 1)
        self.assertEqual(row["adopted_by"], "node-A")

    def test_adoption_requires_evidence_first(self):
        task_id, token_a = self.make_task(rows=(1,))
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 1, "node-A", token_a)
        self.assertEqual(error.exception.status_code, 409)


class K41AllPendingScopeTests(TransferTestBase):
    """口径二：尚待采纳的整行连同剩余事项整体交给 B。"""

    def test_all_pending_moves_even_accepted_but_unadopted_row(self):
        task_id, token_a = self.make_task()
        self.evidence(task_id, 1, "node-A", token_a, reason="第1行失败依据")
        handoff = self.handoff(task_id, SCOPE_ALL)
        accepted = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B")
        )
        token_b = accepted["receipt"]["token"]
        # 整行（含 A 已上传但未采纳的第 1 行）全部交给 B
        self.assertEqual(accepted["transferred_rows"], [1, 2, 3])
        owners = {r["row_no"]: r["owner_node"] for r in get_task(task_id)["rows"]}
        self.assertTrue(all(owner == "node-B" for owner in owners.values()))

        # 移交生效后，A 未取得新资格，重发依据与确认都被拒绝
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 1, "node-A", token_a, reason="重发失败依据")
        self.assertEqual(error.exception.status_code, 403)
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 1, "node-A", token_a)
        self.assertEqual(error.exception.status_code, 403)

        # B 用转办凭据提交第 1 行并确认，报告实际采纳 B 的结论
        self.evidence(task_id, 1, "node-B", token_b, reason="B核验依据")
        adopted = self.adopt(task_id, 1, "node-B", token_b, conclusion="B确认不合格")
        self.assertEqual(adopted["adopted_by"], "node-B")
        # A 早先上传的原件仍保留可只读
        row = next(r for r in get_task(task_id)["rows"] if r["row_no"] == 1)
        submitters = {s["node"] for s in row["submissions"]}
        self.assertEqual(submitters, {"node-A", "node-B"})
        self.assertEqual(row["adopted_by"], "node-B")

    def test_adopted_row_never_transfers_and_keeps_original_verifier(self):
        task_id, token_a = self.make_task()
        self.evidence(task_id, 1, "node-A", token_a)
        self.adopt(task_id, 1, "node-A", token_a, conclusion="转办前已生效")
        handoff = self.handoff(task_id, SCOPE_ALL)
        accepted = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B")
        )
        # 已生效的第 1 行不在交割范围
        self.assertEqual(accepted["transferred_rows"], [2, 3])
        self.assertEqual(accepted["handoff"]["covered_rows"], [2, 3])
        row1 = next(r for r in get_task(task_id)["rows"] if r["row_no"] == 1)
        self.assertEqual(row1["owner_node"], "node-A")
        self.assertEqual(row1["adopted_by"], "node-A")


class HandoffLifecycleTests(TransferTestBase):
    def test_b_cannot_use_credential_before_acceptance(self):
        task_id, token_a = self.make_task()
        handoff = self.handoff(task_id, SCOPE_ALL)
        # 主管已批准、B 也收到接收答复，但受理尚未完成：无有效凭据，交割未发生
        authority = node_authority("node-B", task_id=task_id)
        self.assertEqual(authority["authorized_rows"], [])
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 2, "node-B", "guess-token")
        self.assertEqual(error.exception.status_code, 401)
        # 只有 B 能受理
        with self.assertRaises(HTTPException) as error:
            accept_handoff(handoff["id"],
                           HandoffAcceptance(handoff_id=handoff["id"], node="node-A"))
        self.assertEqual(error.exception.status_code, 403)

    def test_only_supervisor_can_open_handoff_and_wrong_from_node_conflicts(self):
        task_id, _ = self.make_task()
        with self.assertRaises(HTTPException) as error:
            request_handoff(HandoffRequest(
                task_id=task_id, supervisor="旁人", from_node="node-A",
                to_node="node-B", scope=SCOPE_ALL))
        self.assertEqual(error.exception.status_code, 403)
        with self.assertRaises(HTTPException) as error:
            request_handoff(HandoffRequest(
                task_id=task_id, supervisor="主管-甲", from_node="node-Z",
                to_node="node-B", scope=SCOPE_ALL))
        self.assertEqual(error.exception.status_code, 409)

    def test_reject_before_acceptance_leaves_ownership_untouched(self):
        task_id, token_a = self.make_task()
        handoff = self.handoff(task_id, SCOPE_ALL)
        result = reject_handoff(
            handoff["id"], HandoffDecision(handoff_id=handoff["id"], supervisor="主管-甲"))
        self.assertEqual(result["state"], "已驳回")
        with self.assertRaises(HTTPException) as error:
            accept_handoff(handoff["id"],
                           HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        self.assertEqual(error.exception.status_code, 409)
        # A 的承办资格不受影响
        self.evidence(task_id, 1, "node-A", token_a)

    def test_revoke_after_acceptance_invalidates_credential_but_keeps_records(self):
        task_id, _ = self.make_task()
        handoff = self.handoff(task_id, SCOPE_ALL)
        accepted = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        token_b = accepted["receipt"]["token"]
        self.evidence(task_id, 2, "node-B", token_b, reason="已办依据")
        revoked = revoke_handoff(
            handoff["id"], HandoffDecision(handoff_id=handoff["id"], supervisor="主管-甲"))
        self.assertEqual(revoked["state"], "已撤回")
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 3, "node-B", token_b)
        self.assertEqual(error.exception.status_code, 403)
        # 已落原件保留
        row2 = next(r for r in get_task(task_id)["rows"] if r["row_no"] == 2)
        self.assertEqual(len(row2["submissions"]), 1)
        # 非主管不能撤回
        with self.assertRaises(HTTPException) as error:
            revoke_handoff(handoff["id"],
                           HandoffDecision(handoff_id=handoff["id"], supervisor="旁人"))
        self.assertEqual(error.exception.status_code, 403)

    def test_acceptance_is_idempotent_and_returns_same_token(self):
        task_id, _ = self.make_task()
        handoff = self.handoff(task_id, SCOPE_ALL)
        first = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        second = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        self.assertEqual(first["receipt"]["token"], second["receipt"]["token"])
        self.assertEqual(first["transferred_rows"], second["transferred_rows"])


class ReviewVoucherTests(TransferTestBase):
    def _handoff_to_b(self, task_id):
        handoff = self.handoff(task_id, SCOPE_ALL)
        accepted = accept_handoff(
            handoff["id"], HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        return accepted["receipt"]["token"]

    def test_review_voucher_scoped_to_single_row(self):
        task_id, _ = self.make_task()
        token_b = self._handoff_to_b(task_id)
        self.evidence(task_id, 1, "node-B", token_b, reason="B的第1行依据")
        self.adopt(task_id, 1, "node-B", token_b, conclusion="B的结论")

        # 主管委派第三名质控员 C 只复查第 1 行
        review = issue_review(ReviewRequest(
            task_id=task_id, row_no=1, supervisor="主管-甲", reviewer="质控-C"))
        # 未签收前没有复核资格
        self.assertEqual(node_authority("质控-C", task_id=task_id)["authorized_rows"], [])
        accepted = accept_review(
            review["review_id"], ReviewAcceptance(review_id=review["review_id"],
                                                  reviewer="质控-C"))
        token_c = accepted["token"]

        # C 持凭据提交复核意见成功
        opinion = submit_review_opinion(
            review["review_id"],
            ReviewOpinion(review_id=review["review_id"], reviewer="质控-C",
                          token=token_c, opinion="抽样复核通过"))
        self.assertEqual(opinion["row_no"], 1)

        # 复核凭据不能让 C 替 B 改其他行，也不能改被复查行的承办结论
        with self.assertRaises(HTTPException) as error:
            self.evidence(task_id, 2, "质控-C", token_c, reason="越权依据")
        self.assertEqual(error.exception.status_code, 403)
        # 未决行（第 2 行）：C 无承办资格，确认被拒
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 2, "质控-C", token_c, conclusion="越权确认")
        self.assertEqual(error.exception.status_code, 403)
        # 已确认行（第 1 行）：结论冻结只读，C 同样不能改动
        with self.assertRaises(HTTPException) as error:
            self.adopt(task_id, 1, "质控-C", token_c, conclusion="越权改结论")
        self.assertEqual(error.exception.status_code, 409)
        # 复核资格不等于承办资格：C 名下没有承办行，仅持有第 1 行的复核范围
        authority = node_authority("质控-C", task_id=task_id)
        self.assertEqual(authority["authorized_rows"],
                         [{"basis": "复核资格", "review_id": review["review_id"],
                           "row_no": 1, "task_id": task_id}])

    def test_reviewer_must_be_third_party(self):
        task_id, _ = self.make_task()
        with self.assertRaises(HTTPException) as error:
            issue_review(ReviewRequest(task_id=task_id, row_no=1,
                                       supervisor="主管-甲", reviewer="node-A"))
        self.assertEqual(error.exception.status_code, 422)

    def test_revoke_review_keeps_signoff_and_opinions(self):
        task_id, _ = self.make_task()
        token_b = self._handoff_to_b(task_id)
        self.evidence(task_id, 1, "node-B", token_b)
        self.adopt(task_id, 1, "node-B", token_b, conclusion="B结论")
        review = issue_review(ReviewRequest(
            task_id=task_id, row_no=1, supervisor="主管-甲", reviewer="质控-C"))
        accepted = accept_review(
            review["review_id"], ReviewAcceptance(review_id=review["review_id"],
                                                  reviewer="质控-C"))
        token_c = accepted["token"]
        submit_review_opinion(
            review["review_id"],
            ReviewOpinion(review_id=review["review_id"], reviewer="质控-C",
                          token=token_c, opinion="复核意见一"))
        result = revoke_review(
            review["review_id"],
            ReviewDecision(review_id=review["review_id"], supervisor="主管-甲"))
        self.assertTrue(result["retained_signoff"])
        self.assertEqual(len(result["retained_opinions"]), 1)

        # 撤回后再提交意见被拒绝
        with self.assertRaises(HTTPException) as error:
            submit_review_opinion(
                review["review_id"],
                ReviewOpinion(review_id=review["review_id"], reviewer="质控-C",
                              token=token_c, opinion="撤回后意见"))
        self.assertEqual(error.exception.status_code, 403)
        # 原签收与意见仍可只读查询，B 的原结论不受影响
        detail = get_review(review["review_id"])
        self.assertEqual(detail["state"], "已撤回")
        self.assertEqual(len(detail["opinions"]), 1)
        row1 = next(r for r in get_task(task_id)["rows"] if r["row_no"] == 1)
        self.assertEqual(row1["adopted_by"], "node-B")

    def test_only_named_reviewer_can_accept_and_opine(self):
        task_id, _ = self.make_task()
        review = issue_review(ReviewRequest(
            task_id=task_id, row_no=1, supervisor="主管-甲", reviewer="质控-C"))
        with self.assertRaises(HTTPException) as error:
            accept_review(review["review_id"],
                          ReviewAcceptance(review_id=review["review_id"], reviewer="质控-D"))
        self.assertEqual(error.exception.status_code, 403)


class AuthorityReportTests(TransferTestBase):
    def test_authority_report_tracks_handoff_and_revocation(self):
        task_id, token_a = self.make_task(rows=(1, 2))
        before = node_authority("node-A", task_id=task_id)
        self.assertEqual({r["row_no"] for r in before["authorized_rows"]}, {1, 2})

        handoff = self.handoff(task_id, SCOPE_ALL)
        accept_handoff(handoff["id"],
                       HandoffAcceptance(handoff_id=handoff["id"], node="node-B"))
        # A 已无承办行；B 取得全部两行
        self.assertEqual(node_authority("node-A", task_id=task_id)["authorized_rows"], [])
        b_rows = node_authority("node-B", task_id=task_id)
        self.assertEqual({r["row_no"] for r in b_rows["authorized_rows"]}, {1, 2})
        self.assertIn("handoff", {r["kind"] for r in b_rows["receipts"]})

        revoke_handoff(handoff["id"],
                       HandoffDecision(handoff_id=handoff["id"], supervisor="主管-甲"))
        # 撤回后转办回执标记 revoked，报告提交方可据此识别资格失效
        b_after = node_authority("node-B", task_id=task_id)
        handoff_receipt = next(r for r in b_after["receipts"] if r["kind"] == "handoff")
        self.assertTrue(handoff_receipt["revoked"])


if __name__ == "__main__":
    unittest.main()
