# 索引作业推测执行与唯一成果验收庭

# 项目生成提示词：索引作业推测执行与唯一成果验收庭

面向批处理平台与产物验收团队，实现一个离线可运行的云原生业务控制台。场景：同一索引任务为缩短尾部延迟启动多个推测尝试，但只能形成一个可交付成果。边界：仅本地模拟作业尝试及成果对象，不启动真实 Kubernetes Job。

使用 Python 3.11+ 标准库、SQLite、unittest；提供 `python -m jobclaim` 单命令 CLI。每个命令以 SQLite IMMEDIATE 事务写入业务状态与不可变原始事件；相同业务身份和相同内容幂等，冲突内容拒绝；回放要从原始事件重建所有业务表并逐表比较。



三个独立命令：`python -m jobclaim attempt --db state.sqlite --fixture fixtures/attempt_normal.json`, `python -m jobclaim artifact --db state.sqlite --fixture fixtures/artifact_normal.json`, `python -m jobclaim commit --db state.sqlite --fixture fixtures/commit_normal.json`。
回放 `python -m jobclaim replay --db state.sqlite`；测试 `python -m unittest discover -s tests -v`。

### Local lane reservation and consumer pickup

`dispatch` books runner capacity over half-open intervals, activates a booking for a compatible running attempt, and releases it when the attempt stops. `delivery` opens a time-bounded pickup for a committed receipt and accepts a return from its consumer. Both CLI commands accept local fixtures and participate in replay.

### One-shot field media burn recovery

`jobclaim/media.py` adds an accountable burn delivery for a synthetic offline index result written to a one-time field medium. It uses two independent local SQLite databases: the console ledger (the normal event-sourced `media` commands plus `media_grants`/`media_requests`/`media_observations`/`media_formal_deliveries`/pickup tables, all covered by `replay`) and `MediaDevice`, a minimal device with an append-only order journal, actual burn receipts read per media slot (`S` main, `T` independent sample), and a device-computed receipt seal. A formal burn needs exactly one recipe authorization grounded in an accepted `commit_receipts`; the final formal result is signed by the material supervisor only after a genuine device receipt matches the authorized digest and the whole chunk-recomputed product. Recovery after independent console/device restarts reads the device to distinguish the two indistinguishable histories (A already sealed `S` vs A still in flight with an empty slot); an empty slot never implies the original request vanished, and no second irreversible command is sent to `S` while the ambiguity is open. The field shift may instead burn one differently identified, `待补正`-marked discardable sample in `T` for customer pickup; the supervisor role only reads spare-slot evidence and cannot produce samples. `tests/test_media_recovery.py` is the two-database driver: it builds both runnable disk states, closes/reopens both sides, drives trial pickup and in-flight sealing, and asserts main-slot at-most-once burning, device-receipt-only confirmation, tamper rejection, unique formal delivery, and replay verification. Run it with `python -m unittest tests.test_media_recovery -v` or the full `python -m unittest discover -s tests -v`.
