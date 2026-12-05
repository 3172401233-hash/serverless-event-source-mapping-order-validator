# -*- coding: utf-8 -*-
"""esm_simulator 的单元测试（python -m unittest）。"""

import unittest

from esm_simulator import Simulator, run_simulation


def base_events(**overrides):
    events = [
        {"type": "mapping", "action": "create", "mapping_id": "m1",
         "function": "fn", "batch_size": 2},
        {"type": "mapping", "action": "create", "mapping_id": "m2",
         "function": "fn", "batch_size": 2},
        {"type": "key", "key": "k", "count": 4},
    ]
    return events


class TestOrdering(unittest.TestCase):
    def test_single_mapping_in_order(self):
        report = run_simulation([
            {"type": "mapping", "action": "create", "mapping_id": "m1",
             "function": "fn", "batch_size": 10},
            {"type": "key", "key": "k", "count": 5},
            {"type": "batch"},
        ])
        self.assertEqual(report["out_of_order"], [])
        self.assertEqual(report["duplicates"], [])
        self.assertEqual(report["remaining_queue"], [])
        self.assertEqual(len(report["invocations"]), 1)
        self.assertEqual(
            report["invocations"][0]["messages"],
            ["msg-1", "msg-2", "msg-3", "msg-4", "msg-5"],
        )

    def test_scaled_out_segments_break_key_order_after_failure(self):
        """并发扩容后分段被不同调用处理，首段失败回队首重试导致乱序。"""
        report = run_simulation(base_events() + [
            {"type": "batch"},                      # inv-1: msg1,2  inv-2: msg3,4
            {"type": "failure", "invocation": "inv-1"},  # 首段整体失败回队首
            {"type": "retry"},                      # inv-3 重新处理 msg1,2
        ])
        # 分段归属：两个映射各取一段。
        self.assertEqual(report["invocations"][0]["mapping"], "m1")
        self.assertEqual(report["invocations"][1]["mapping"], "m2")
        self.assertEqual(report["invocations"][1]["status"], "committed")
        # msg-3/4 先于 msg-1/2 处理完成 → 按 key 顺序失效。
        violated = {r["message"] for r in report["out_of_order"]}
        self.assertEqual(violated, {"msg-1", "msg-2"})
        for record in report["out_of_order"]:
            self.assertEqual(record["key"], "k")
            self.assertEqual(record["after_seq"], 4)
        # 整体失败不产生重复。
        self.assertEqual(report["duplicates"], [])
        self.assertTrue(any("整体失败" in a for a in report["recovery_actions"]))
        self.assertTrue(any("重试周期" in a for a in report["recovery_actions"]))

    def test_partial_batch_failure_causes_duplicates(self):
        """部分批失败：失败项及其后的消息已执行却回到队首，重试后重复。"""
        report = run_simulation([
            {"type": "mapping", "action": "create", "mapping_id": "m1",
             "function": "fn", "batch_size": 4},
            {"type": "key", "key": "k", "count": 4},
            {"type": "batch"},
            {"type": "failure", "invocation": "inv-1",
             "failed_message": "msg-3"},
            {"type": "retry"},
        ])
        dup_messages = {d["message"] for d in report["duplicates"]}
        self.assertEqual(dup_messages, {"msg-3", "msg-4"})
        for dup in report["duplicates"]:
            self.assertEqual(dup["times"], 2)
            self.assertEqual(dup["invocations"], ["inv-1", "inv-2"])
        # 失败项之前的消息只处理一次。
        self.assertNotIn("msg-1", dup_messages)
        self.assertNotIn("msg-2", dup_messages)
        self.assertTrue(any("部分失败" in a for a in report["recovery_actions"]))
        self.assertEqual(report["stats"]["duplicate_count"], 2)

    def test_full_failure_requeues_to_head_without_duplicates(self):
        report = run_simulation([
            {"type": "mapping", "action": "create", "mapping_id": "m1",
             "function": "fn", "batch_size": 2},
            {"type": "key", "key": "k", "count": 2},
            {"type": "batch"},
            {"type": "failure", "invocation": "inv-1"},
            {"type": "retry"},
        ])
        self.assertEqual(report["duplicates"], [])
        self.assertEqual(report["out_of_order"], [])
        self.assertEqual(report["remaining_queue"], [])
        statuses = [inv["status"] for inv in report["invocations"]]
        self.assertEqual(statuses, ["failed", "committed"])


class TestMappingLifecycle(unittest.TestCase):
    def test_mapping_delete_requeues_in_flight(self):
        report = run_simulation(base_events() + [
            {"type": "batch"},   # inv-1 (m1): msg1,2   inv-2 (m2): msg3,4
            {"type": "mapping", "action": "delete", "mapping_id": "m1"},
            {"type": "batch"},   # inv-2 提交；m2 接管回到队首的 msg1,2
        ])
        cancelled = [i for i in report["invocations"] if i["status"] == "cancelled"]
        self.assertEqual(len(cancelled), 1)
        self.assertEqual(cancelled[0]["mapping"], "m1")
        self.assertTrue(any("已删除" in a for a in report["recovery_actions"]))
        # msg1,2 在 msg3,4 之后才被处理 → 乱序。
        violated = {r["message"] for r in report["out_of_order"]}
        self.assertEqual(violated, {"msg-1", "msg-2"})
        # 被删除的映射不再参与派发。
        later = [i for i in report["invocations"] if i["invocation"] != "inv-1"]
        self.assertTrue(all(i["mapping"] == "m2" for i in later))

    def test_delete_unknown_mapping_is_ignored(self):
        report = run_simulation([
            {"type": "mapping", "action": "delete", "mapping_id": "ghost"},
        ])
        self.assertTrue(any("不存在" in n for n in report["notes"]))

    def test_pause_and_resume(self):
        report = run_simulation(base_events() + [
            {"type": "pause", "mapping_id": "m1", "action": "pause"},
            {"type": "batch"},   # 只有 m2 轮询
            {"type": "key", "key": "k", "count": 2},
            {"type": "pause", "mapping_id": "m1", "action": "resume"},
            {"type": "batch"},   # m1 恢复后重新参与
        ])
        first_cycle = report["invocations"][0]
        self.assertEqual(first_cycle["mapping"], "m2")
        mappings_used = {i["mapping"] for i in report["invocations"]}
        self.assertEqual(mappings_used, {"m1", "m2"})
        self.assertTrue(any("已暂停" in a for a in report["recovery_actions"]))
        self.assertTrue(any("已恢复" in a for a in report["recovery_actions"]))


class TestConcurrency(unittest.TestCase):
    def test_concurrency_cap_limits_in_flight(self):
        report = run_simulation(base_events() + [
            {"type": "concurrency", "function": "fn", "limit": 1},
            {"type": "batch"},   # 上限 1：只派发 inv-1
            {"type": "batch"},   # inv-1 提交后派发 inv-2
        ])
        self.assertEqual(len(report["invocations"]), 2)
        self.assertTrue(any("并发上限" in n for n in report["notes"]))
        # 每个批次都遵守 batch_size。
        for inv in report["invocations"]:
            self.assertEqual(len(inv["messages"]), 2)

    def test_concurrency_limit_can_be_raised(self):
        report = run_simulation(base_events() + [
            {"type": "key", "key": "k", "count": 2},
            {"type": "concurrency", "function": "fn", "limit": 1},
            {"type": "batch"},
            {"type": "concurrency", "function": "fn", "limit": 5},
            {"type": "batch"},
        ])
        self.assertEqual(len(report["invocations"]), 3)


class TestInputValidation(unittest.TestCase):
    def test_unknown_event_type_raises(self):
        sim = Simulator()
        with self.assertRaises(ValueError):
            sim.apply({"type": "bogus"})

    def test_failure_for_unknown_invocation_is_ignored(self):
        report = run_simulation([
            {"type": "mapping", "action": "create", "mapping_id": "m1",
             "function": "fn", "batch_size": 2},
            {"type": "failure", "invocation": "inv-99"},
        ])
        self.assertTrue(any("被忽略" in n for n in report["notes"]))

    def test_failed_message_must_be_in_batch(self):
        sim = Simulator()
        sim.apply({"type": "mapping", "action": "create", "mapping_id": "m1",
                   "function": "fn", "batch_size": 2})
        sim.apply({"type": "key", "key": "k", "count": 2})
        sim.apply({"type": "batch"})
        with self.assertRaises(ValueError):
            sim.apply({"type": "failure", "invocation": "inv-1",
                       "failed_message": "msg-99"})

    def test_explicit_seqs(self):
        report = run_simulation([
            {"type": "mapping", "action": "create", "mapping_id": "m1",
             "function": "fn", "batch_size": 10},
            {"type": "key", "key": "k", "seqs": [3, 1, 2]},
            {"type": "batch"},
        ])
        # 入队顺序本身乱序时，按 key 检测能发现 seq 回退。
        self.assertEqual(len(report["out_of_order"]), 2)


if __name__ == "__main__":
    unittest.main()
