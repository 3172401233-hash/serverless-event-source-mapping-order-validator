# -*- coding: utf-8 -*-
"""事件源映射顺序验证模拟器。

在同一个队列上配置多个事件源映射（Event Source Mapping）时，
函数并发扩容会把队列分段交给不同调用处理，按 key 的处理顺序因此
可能失效；失败批次重新回到队首重试又会引入乱序与重复。

本模块以确定性事件驱动的方式模拟这一过程，完全不调用真实的
FaaS / Lambda 服务。输入为一串事件（mapping / batch / key /
concurrency / failure / retry / pause），输出每批消息归属与顺序、
乱序处理记录、重复批次记录以及恢复动作。

兼容 Python 3.8.2（不使用 3.9+ 语法）。
"""

import json
from collections import defaultdict, deque


class Message(object):
    """队列中的一条消息。"""

    __slots__ = ("msg_id", "key", "seq")

    def __init__(self, msg_id, key, seq):
        self.msg_id = msg_id
        self.key = key
        self.seq = seq  # 该 key 内的单调递增序号

    def to_dict(self):
        return {"id": self.msg_id, "key": self.key, "seq": self.seq}


class Invocation(object):
    """一次函数调用，对应一个批次。"""

    __slots__ = ("inv_id", "mapping_id", "function", "messages", "status")

    def __init__(self, inv_id, mapping_id, function, messages):
        self.inv_id = inv_id
        self.mapping_id = mapping_id
        self.function = function
        self.messages = list(messages)
        self.status = "in_flight"  # in_flight / committed / failed / cancelled

    def to_dict(self):
        return {
            "invocation": self.inv_id,
            "mapping": self.mapping_id,
            "function": self.function,
            "messages": [m.msg_id for m in self.messages],
            "keys": [m.key for m in self.messages],
            "status": self.status,
        }


class EventSourceMapping(object):
    """一条事件源映射。"""

    __slots__ = ("mapping_id", "function", "batch_size", "paused")

    def __init__(self, mapping_id, function, batch_size):
        self.mapping_id = mapping_id
        self.function = function
        self.batch_size = batch_size
        self.paused = False


class Simulator(object):
    """事件驱动的队列 / 映射 / 并发模拟器。"""

    def __init__(self):
        self.queue = deque()
        self.mappings = {}            # mapping_id -> EventSourceMapping（保持创建顺序）
        self.concurrency_limits = {}  # function -> 并发上限（缺省为不限）
        self.in_flight = []           # 仍在执行的 Invocation，按派发顺序
        self.invocations = []         # 全部调用记录
        self.processed_count = defaultdict(int)
        self.processed_by = defaultdict(list)       # msg_id -> [invocation, ...]
        self.last_committed_seq = defaultdict(int)  # key -> 已处理的最大 seq
        self.key_counters = defaultdict(int)
        self.msg_counter = 0
        self.inv_counter = 0
        self.out_of_order = []
        self.duplicates = []
        self.recovery_actions = []
        self.notes = []

    # ------------------------------------------------------------------ API

    def run(self, events):
        """依次应用事件并返回报告。"""
        for event in events:
            self.apply(event)
        self._finalize()
        return self.report()

    def apply(self, event):
        etype = event.get("type")
        handler = {
            "mapping": self._on_mapping,
            "key": self._on_key,
            "concurrency": self._on_concurrency,
            "batch": self._on_batch,
            "failure": self._on_failure,
            "retry": self._on_retry,
            "pause": self._on_pause,
        }.get(etype)
        if handler is None:
            raise ValueError("未知事件类型: %r" % etype)
        handler(event)

    def report(self):
        return {
            "invocations": [inv.to_dict() for inv in self.invocations],
            "out_of_order": list(self.out_of_order),
            "duplicates": list(self.duplicates),
            "recovery_actions": list(self.recovery_actions),
            "remaining_queue": [m.to_dict() for m in self.queue],
            "notes": list(self.notes),
            "stats": {
                "messages_enqueued": self.msg_counter,
                "messages_processed": sum(self.processed_count.values()),
                "invocations_total": len(self.invocations),
                "out_of_order_count": len(self.out_of_order),
                "duplicate_count": len(self.duplicates),
                "recovery_action_count": len(self.recovery_actions),
            },
        }

    # -------------------------------------------------------------- events

    def _on_mapping(self, event):
        action = event.get("action", "create")
        mapping_id = event["mapping_id"]
        if action == "create":
            self.mappings[mapping_id] = EventSourceMapping(
                mapping_id,
                event.get("function", "fn"),
                int(event.get("batch_size", 10)),
            )
        elif action == "delete":
            mapping = self.mappings.pop(mapping_id, None)
            if mapping is None:
                self.notes.append("映射 %s 不存在，删除被忽略" % mapping_id)
                return
            # 删除映射时，其在途调用被取消，消息回到队首等待其他映射接管。
            requeued = []
            still_flying = []
            for inv in self.in_flight:
                if inv.mapping_id == mapping_id:
                    inv.status = "cancelled"
                    requeued.extend(inv.messages)
                else:
                    still_flying.append(inv)
            self.in_flight = still_flying
            if requeued:
                self._requeue_front(requeued)
                self.recovery_actions.append(
                    "映射 %s 已删除：%d 条在途消息被取消并回到队首"
                    % (mapping_id, len(requeued))
                )
            else:
                self.recovery_actions.append(
                    "映射 %s 已删除：无在途消息需要恢复" % mapping_id
                )
        else:
            raise ValueError("未知 mapping 动作: %r" % action)

    def _on_key(self, event):
        """入队某个 key 的消息，可选 count 或显式 seq 列表。"""
        key = event["key"]
        seqs = event.get("seqs")
        if seqs is None:
            count = int(event.get("count", 1))
            seqs = [self.key_counters[key] + i + 1 for i in range(count)]
        for seq in seqs:
            self.msg_counter += 1
            self.key_counters[key] = max(self.key_counters[key], seq)
            self.queue.append(
                Message("msg-%d" % self.msg_counter, key, seq)
            )

    def _on_concurrency(self, event):
        function = event.get("function", "fn")
        limit = event.get("limit")
        if limit is None:
            self.concurrency_limits.pop(function, None)
        else:
            self.concurrency_limits[function] = int(limit)

    def _on_batch(self, event):
        self._dispatch_cycle("batch")

    def _on_retry(self, event):
        recovered = self._dispatch_cycle("retry")
        if recovered:
            self.recovery_actions.append(
                "重试周期：%d 个新批次从队首重新派发" % recovered
            )
        else:
            self.notes.append("重试周期：队列为空或并发已满，未派发新批次")

    def _on_pause(self, event):
        mapping_id = event["mapping_id"]
        action = event.get("action", "pause")
        mapping = self.mappings.get(mapping_id)
        if mapping is None:
            self.notes.append("映射 %s 不存在，%s 被忽略" % (mapping_id, action))
            return
        mapping.paused = action == "pause"
        if mapping.paused:
            self.recovery_actions.append(
                "映射 %s 已暂停：停止轮询，在途调用继续执行" % mapping_id
            )
        else:
            self.recovery_actions.append(
                "映射 %s 已恢复：重新开始轮询" % mapping_id
            )

    def _on_failure(self, event):
        """失败事件：指定在途调用失败，其余在途调用按派发顺序提交。"""
        target_id = event["invocation"]
        failed_message = event.get("failed_message")
        target = None
        others = []
        for inv in self.in_flight:
            if inv.inv_id == target_id:
                target = inv
            else:
                others.append(inv)
        if target is None:
            self.notes.append("调用 %s 不在在途集合中，失败事件被忽略" % target_id)
            return
        # 其他在途调用正常完成。
        for inv in others:
            self._commit(inv)
        self.in_flight = []
        # 处理失败批次（整体或部分）。
        messages = target.messages
        if failed_message is None:
            fail_index = 0
        else:
            fail_index = None
            for i, msg in enumerate(messages):
                if msg.msg_id == failed_message:
                    fail_index = i
                    break
            if fail_index is None:
                raise ValueError(
                    "消息 %r 不在批次 %s 中" % (failed_message, target_id)
                )
        committed = messages[:fail_index]
        returned = messages[fail_index:]
        for msg in committed:
            self._process(msg, target)
        if failed_message is None:
            # 整体失败：函数未产生已确认的副作用，消息直接回到队首。
            target.status = "failed"
            self._requeue_front(returned)
            self.recovery_actions.append(
                "批次 %s 整体失败：%d 条消息已回到队首等待重试"
                % (target_id, len(returned))
            )
        else:
            # 部分批失败：失败项之前的消息确认删除；失败项及其后的消息
            # 实际已被函数执行过（产生副作用），但仍会回到队首重试，
            # 因此被再次处理时会记为重复。
            target.status = "failed"
            for msg in returned:
                self._process(msg, target)
            self._requeue_front(returned)
            self.recovery_actions.append(
                "批次 %s 部分失败（首个失败项 %s）：%d 条已确认，"
                "%d 条已执行但回到队首等待重试"
                % (target_id, failed_message, len(committed), len(returned))
            )

    # ------------------------------------------------------------- helpers

    def _dispatch_cycle(self, label):
        """先提交上一周期仍在途的调用，再按映射轮询派发新批次。

        返回新派发的批次数量。
        """
        for inv in self.in_flight:
            self._commit(inv)
        self.in_flight = []
        dispatched = 0
        active = [m for m in self.mappings.values() if not m.paused]
        while self.queue and active:
            progressed = False
            for mapping in active:
                if not self.queue:
                    break
                if not self._has_capacity(mapping.function):
                    self.notes.append(
                        "函数 %s 达到并发上限，%s 周期内暂停派发"
                        % (mapping.function, label)
                    )
                    continue
                take = min(mapping.batch_size, len(self.queue))
                batch = [self.queue.popleft() for _ in range(take)]
                self.inv_counter += 1
                inv = Invocation(
                    "inv-%d" % self.inv_counter,
                    mapping.mapping_id,
                    mapping.function,
                    batch,
                )
                self.invocations.append(inv)
                self.in_flight.append(inv)
                dispatched += 1
                progressed = True
            if not progressed:
                break
        return dispatched

    def _has_capacity(self, function):
        limit = self.concurrency_limits.get(function)
        if limit is None:
            return True
        running = sum(1 for inv in self.in_flight if inv.function == function)
        return running < limit

    def _commit(self, inv):
        inv.status = "committed"
        for msg in inv.messages:
            self._process(msg, inv)

    def _process(self, msg, inv):
        """记录一次消息处理：更新重复与按 key 顺序的检测状态。"""
        self.processed_count[msg.msg_id] += 1
        self.processed_by[msg.msg_id].append(inv.inv_id)
        if self.processed_count[msg.msg_id] > 1:
            self.duplicates.append({
                "message": msg.msg_id,
                "key": msg.key,
                "seq": msg.seq,
                "times": self.processed_count[msg.msg_id],
                "invocations": list(self.processed_by[msg.msg_id]),
            })
        last = self.last_committed_seq[msg.key]
        if msg.seq <= last:
            self.out_of_order.append({
                "key": msg.key,
                "message": msg.msg_id,
                "seq": msg.seq,
                "after_seq": last,
                "invocation": inv.inv_id,
            })
        self.last_committed_seq[msg.key] = max(last, msg.seq)

    def _requeue_front(self, messages):
        """把消息按原顺序放回队首（失败批次回到队首重试）。"""
        for msg in reversed(list(messages)):
            self.queue.appendleft(msg)

    def _finalize(self):
        """事件流结束时，仍在途的调用视为正常完成。"""
        for inv in self.in_flight:
            self._commit(inv)
        self.in_flight = []


def run_simulation(events):
    """便捷入口：传入事件列表，返回报告字典。"""
    return Simulator().run(events)


def main(argv=None):
    import sys

    argv = list(sys.argv[1:] if argv is None else argv)
    if argv:
        with open(argv[0], "r", encoding="utf-8") as fh:
            events = json.load(fh)
    else:
        events = json.load(sys.stdin)
    report = run_simulation(events)
    json.dump(report, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
