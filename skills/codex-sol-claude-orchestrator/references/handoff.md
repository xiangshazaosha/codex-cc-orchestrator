# 并行与接手

## 确需并行

- 在各子单的 `task` 写明依赖、写入范围和唯一整合者。共享锁文件、生成物、测试数据也算冲突，留给整合者或串行。
- `run_jobs` 只放独立子单，各用唯一 ID、非空标准、`review=false`，批次外层设 `background`。逐项查 `results[]`，不整批重发。
- 必需子单全部执行成功后，另用新 ID 派整合单 `run_job`，显式设 `review=true`，带总目标、全量标准、产物与证据，联测后审核。仅受影响的下游证据需更新。N 个纯执行子单加整合和审核，未返修时最多 N + 2 次调用。

## 已有单：按顺序判断

沿用原 `job_id` 和 `cwd`。后台用 `wait_job`，`after_cursor` 首次为 0，此后取该单上次的 `cursor`，如 `wait_sec=10`。终止或异常再用 `get_job_status` 取详情；它没有 `terminal`。若两次查询的游标不同，按新游标再确认终态。旧端无等待工具时只间隔查状态。

| 观察 | 动作 |
| --- | --- |
| 查询出错、`found=false` 或绑定不明 | 核对原单和连接，不换 ID 重派，不用 `review_task` 探测。 |
| 取消待确认 | 等对应 `request_id` 的 `cancel.state=ACKNOWLEDGED` 且 `cancel.stopped=true`。停止不代表回滚或授权重启。 |
| `terminal=false` | 即使暂显 `COMPLETED` 或 `REVIEW_FAILED` 也只等待；只问进度则报告后停。 |
| 仅获查询授权、硬预算耗尽或有权限、计费、协议错误 | 只交接，不重试。手工恢复另计预算，需重新传适用的 `timeout_sec`、`model`、`effort`。 |
| `EXECUTION_INCOMPLETE` 或原阻塞已解决 | 确认无重叠写入且 `execution_session_confirmed=true` 才能在授权内续跑。未确认不重派。 |
| `REVIEW_INCOMPLETE` 或审核 `FAILED` | 没有裁决，解决原因后仅补新审核。 |
| 本轮审核已完成且 `FAIL` | 有另行授权才将缺口和证据退回原执行者，修复后全新再审。 |
| 执行完成，审核为空或 `STALE` | 旧 PASS 无效；子单交整合者，最终结果标待审。 |

- **续跑**：`continue_task` 沿用原单 ID、目录和 `execution_session_id`，用 `feedback` 只补差量，不传根。先让 CC 核对已有写入，避免重复操作。单独续跑不自动审核。
- **补审**：`review_task` 沿用原任务全文、标准原序和目录，带最新执行摘要，保留原 `verification` 要求。不得恢复或复制执行会话；缺原文先找原单。
- **交接**：返修后取终态同轮的 `execution_result` 和 `review_result`，别用首轮摘要。仅转述 `review_completed=true` 且状态一致的本轮裁决，缺失或截断的证据如实标明。快照 `prepared` 不代表跑过，`runs=0` 即未跑，按实际退出结果报告。累计调用次数取 `usage.total.calls`，不重复累加或推算账单。
