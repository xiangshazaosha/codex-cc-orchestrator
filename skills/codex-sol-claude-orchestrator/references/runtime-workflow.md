# 运行时工作流（按需读取）

MCP 仍是薄确定性层：不拆任务、不创造 acceptance、不做语义进展判断。以下为当前工作树实现。

## 执行与审核

- `execute_task`：只执行。`background=true` 返回 `QUEUED` 与未确认的预分配 session；用
  `wait_job`/`get_job_status` 取最终状态。只有 SDK 流回报相同 session id 才算确认，才可续跑。
- `review_task`：始终全新会话。默认 Read/Grep/Glob、只读、不运行测试；`verification` 为显式
  运行时验证能力。
- `continue_task`：只恢复该 job 已确认的 execution session，没有 `project_root` 入参，不能扩权。
- `run_job`：一次确定性流程。`review=false` 绝无隐藏审核；`review=true` 需要非空 acceptance。
  `repair_rounds>0` 是显式 opt-in，要求 `review=true`。
- `run_jobs`：只接收已经独立的 Job；写入范围重叠时由调用方串行。后台批次仍受进程 scheduler 限制。

## 后台、等待与活动

- `background=true` 适用于 execute/review/continue/run_job/run_jobs。提交阶段完成后才返回
  `QUEUED`；实际工作受原 scheduler 与状态机约束，不自动重启 CC。
- `wait_job(job_id, cwd, after_cursor, wait_sec, include_result)` 只读 SQLite，轮询
  `revision` 游标、状态、取消与紧凑 activity，不调用模型。`wait_sec` 受 `MCP_WAIT_MAX_SEC`
  （默认 30s）约束。`timed_out=true` 只表示本次等待结束，任务继续。
- `activity` 只有阶段、最近工具名、事件时间和 session 确认；不是进度百分比。活动不等于
  有效进展，也不代表成功。
- 硬预算：每次调用 `timeout_sec` 仍是硬超时；`run_job` 的 `budget_sec` 是整条流程硬预算，
  到点不再启动新阶段，运行中的阶段以剩余时间作为硬超时。软预算
  `soft_timeout_sec`/`soft_budget_sec` 只记录 `soft_budget_exceeded`，不杀任务。
- 达到预算时返回 `BUDGET_EXHAUSTED`（若审核尚未开始，状态为 `REVIEW_INCOMPLETE`）；
  不会为了继续 workflow 擅自延期。

## 有界返修

```
execute -> fresh review
  PASS -> COMPLETED
  FAIL -> repair_rounds 允许? -> continue(原 execution session, 审核反馈)
                               -> fresh review（新 session，最多 repair_rounds 轮）
  review 未完成/执行 BLOCKED/预算耗尽 -> 停止并一次汇总
```

调用上限为 `1 次初次执行 + 1 次初次审核 + repair_rounds × (1 次续跑 + 1 次审核)`。
`repair_rounds=0` 保持旧行为：FAIL 即 `REVIEW_FAILED`，由调用方决定。返修反馈由 MCP
按结构化 unmet_criteria/evidence 生成，不做语义判断；审核始终新会话。达到轮次或预算
时 `repair.stop_reason` 为 `round_limit`/`budget_exhausted` 等。

## 取消与恢复

- `cancel_job(job_id, cwd, stage?, wait_sec?)` 只记录授权请求，不直接杀进程或共享服务。
  实际持有任务的进程（owner）通过持久请求停止对应 stage、关闭 SDK 流、写 INCOMPLETE/
  CANCELLED 证据，完成后才把请求置为 `ACKNOWLEDGED`。`stopped=true` 仅在确认后出现。
- 请求未确认前，同一 job 的 review/continue/替代工作会被拒绝；不要并发写入。owner 已由
  OS 锁证明死亡时，恢复流程先标记任务终止，再以 recovery 身份确认取消。
- 取消后若 execution session 已确认，仍可按原规则 `continue_task` 安全恢复；未确认则用新
  job_id。审核用新会话恢复。客户端等待超时、MCP 关闭或静默都不是自动取消。
- 后台工作不跨 MCP 进程重启存活；重启后 active owner 的任务保留，已证明死亡 owner 的任务
  标记对应 INCOMPLETE 并结束 invocation 记录。

## 审核的运行时验证

`verification` 是显式 opt-in。MCP 将当前 cwd 固定为快照，在独立验证目录运行全新审核：

- 审核者只读快照；只能修改 `writable_paths` 声明的测试路径；不得修改实现源码。
- 审核者没有 Bash；只能通过进程内 `mcp__verify__run` 按 index 运行调用方批准的 argv
  命令。命令使用净化环境（不继承 provider 凭据），完整日志留在本地证据目录。
- SDK PreToolUse 策略拦截越界读取/写入和未批准命令。复制目录加提示词本身不是隔离。
- 审核前后校验正式树与快照实现哈希；正式树变化或实现文件越界修改会使审核
  `VERIFICATION_INTEGRITY`，不得返回 PASS。
- `mode="tool"` 的强制边界是 SDK 工具策略 + MCP 命令执行器；批准命令仍以当前账户运行，
  因此调用方只能批准可信测试命令，网络/外部写入属于显式授权范围。
- `mode="strict"` 额外要求 OS 沙箱执行批准命令（当前支持 Linux bubblewrap，测试命令只读
  绑定正式树、独立可写快照、无网络）。平台无可用沙箱时在调用前返回
  `VERIFICATION_UNSUPPORTED`；Windows 当前没有已实现的严格模式，不得把只读审核描述成
  运行时验证。`ping.verification_os_isolation` 为 null 表示本机无严格机制，
  `verification_tool_policy=true` 只表示工具策略可用。需要严格隔离时的选项：在 Linux +
  bwrap 运行审核，或另行批准建设/接入 Windows 沙箱；这是唯一需要用户决策的隔离能力缺口。

## 结果与证据

- 结果只含状态、session、摘要、变更、验证、紧凑审核结论、用量与元数据；不返回完整
  transcript、代码、diff 或长日志。
- `requested_model`/`requested_effort` 是调用方请求值；`reported_model`/`reported_provider`
  只取 SDK 报告值，缺失为 null（unknown），不额外调用模型探测身份或供应商，也不自动升档。
- 验证证据默认保存在 `VERIFICATION_DIR/<job>/<review>/evidence`；快照工作区同目录，便于
  复核新增测试与命令结果。证据含本机绝对路径，只用于本地交接。
