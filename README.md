# 索引作业推测执行与唯一成果验收庭

# 项目生成提示词：索引作业推测执行与唯一成果验收庭

面向批处理平台与产物验收团队，实现一个离线可运行的云原生业务控制台。场景：同一索引任务为缩短尾部延迟启动多个推测尝试，但只能形成一个可交付成果。边界：仅本地模拟作业尝试及成果对象，不启动真实 Kubernetes Job。

使用 Python 3.11+ 标准库、SQLite、unittest；提供 `python -m jobclaim` 单命令 CLI。每个命令以 SQLite IMMEDIATE 事务写入业务状态与不可变原始事件；相同业务身份和相同内容幂等，冲突内容拒绝；回放要从原始事件重建所有业务表并逐表比较。



三个独立命令：`python -m jobclaim attempt --db state.sqlite --fixture fixtures/attempt_normal.json`, `python -m jobclaim artifact --db state.sqlite --fixture fixtures/artifact_normal.json`, `python -m jobclaim commit --db state.sqlite --fixture fixtures/commit_normal.json`。
回放 `python -m jobclaim replay --db state.sqlite`；测试 `python -m unittest discover -s tests -v`。

### Offline worker scoring

`python -B -m jobclaim score-compact --fixture fixtures/scoring_block_a.json`
encodes a worker's raw adjustments as a legacy saturated state transition.
The `segments receive` operation accepts the fixed-size worker capsule for one
job slot. `score advance` applies the next available slot to the checkpoint
and `score publish` emits the result at the expected slot boundary. Raw inputs
are held by the worker and never sent to the SQLite reducer; the worker digest
and bounded transition table are retained.
