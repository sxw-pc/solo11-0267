# 索引作业推测执行与唯一成果验收庭

# 项目生成提示词：索引作业推测执行与唯一成果验收庭

面向批处理平台与产物验收团队，实现一个离线可运行的云原生业务控制台。场景：同一索引任务为缩短尾部延迟启动多个推测尝试，但只能形成一个可交付成果。边界：仅本地模拟作业尝试及成果对象，不启动真实 Kubernetes Job。

使用 Python 3.11+ 标准库、SQLite、unittest；提供 `python -m jobclaim` 单命令 CLI。每个命令以 SQLite IMMEDIATE 事务写入业务状态与不可变原始事件；相同业务身份和相同内容幂等，冲突内容拒绝；回放要从原始事件重建所有业务表并逐表比较。



三个独立命令：`python -m jobclaim attempt --db state.sqlite --fixture fixtures/attempt_normal.json`, `python -m jobclaim artifact --db state.sqlite --fixture fixtures/artifact_normal.json`, `python -m jobclaim commit --db state.sqlite --fixture fixtures/commit_normal.json`。
回放 `python -m jobclaim replay --db state.sqlite`；测试 `python -m unittest discover -s tests -v`。

## 本地块卷恢复原件

`blockdev capture-put` 捕获不可变的单字节合成扇区，`capture-scan` 校验单块摘要并读回指定采集流的当前可用样本，`capture-retire` 摘除已经判定无效的读证。`parity witness-import` 收录独立的幸存 XOR 校验扇区，`stripe-check` 读取指定捕获并按字节实际比较校验值。目前只检查单条条带，维护台要自行判断多个条带能否形成一份可挂载块卷。

```text
python -B -m jobclaim blockdev --db local-block.sqlite --fixture fixtures/block_cut_inputs.json
python -B -m jobclaim replay --db local-block.sqlite
```
