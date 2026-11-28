# 索引作业推测执行与唯一成果验收庭

# 项目生成提示词：索引作业推测执行与唯一成果验收庭

面向批处理平台与产物验收团队，实现一个离线可运行的云原生业务控制台。场景：同一索引任务为缩短尾部延迟启动多个推测尝试，但只能形成一个可交付成果。边界：仅本地模拟作业尝试及成果对象，不启动真实 Kubernetes Job。

使用 Python 3.11+ 标准库、SQLite、unittest；提供 `python -m jobclaim` 单命令 CLI。每个命令以 SQLite IMMEDIATE 事务写入业务状态与不可变原始事件；相同业务身份和相同内容幂等，冲突内容拒绝；回放要从原始事件重建所有业务表并逐表比较。



三个独立命令：`python -m jobclaim attempt --db state.sqlite --fixture fixtures/attempt_normal.json`, `python -m jobclaim artifact --db state.sqlite --fixture fixtures/artifact_normal.json`, `python -m jobclaim commit --db state.sqlite --fixture fixtures/commit_normal.json`。
回放 `python -m jobclaim replay --db state.sqlite`；测试 `python -m unittest discover -s tests -v`。

### Local lane reservation and consumer pickup

`dispatch` books runner capacity over half-open intervals, activates a booking for a compatible running attempt, and releases it when the attempt stops. `delivery` opens a time-bounded pickup for a committed receipt and accepts a return from its consumer. Both CLI commands accept local fixtures and participate in replay.

### Commitments before the maintenance state is revealed

A run whose promise must be signed before the maintenance signal arrives still
lands a *real* reservation through `book`/`activate`; a `deferred` decision
lands none.

- `probe` registers a real occupancy (the published probe) that books a seat
  immediately and cannot be preempted or borrowed.
- `plan` records one step of one state's plan; `contract` registers a `fixed`
  contract (pinned to one port, forbidden to switch lane) or a `variable`
  contract.
- `commit` signs a real booking only when the first step provably completes in
  every still-legal state: a `variable` contract needs one shared prepare lane
  that is not one of the conditional successor lanes (E or W), and a `fixed`
  contract needs its pinned port to be the only lane the surviving plans use,
  or an earlier maintenance-cancellation proof. Two states that each need a
  mutually exclusive first step are only deferred.
- `settle` reveals the state, confirms the planned successor on that lane, and
  defers instead of switching a pinned lane.

`python -m jobclaim dispatch --db state.sqlite --fixture fixtures/dispatch_commitment.json`
