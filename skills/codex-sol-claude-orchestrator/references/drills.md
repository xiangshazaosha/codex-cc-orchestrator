# 离线演练

以下均为虚构输入，只推演，不实际调用。示例按字段名传参。各分支独立，只有明确授权才可追加调用。

## 一单执行与新审

`run_job`：最多两次 CC 调用，已含一次全新只读审核。

```json
{
  "job_id":"import-7", "cwd":"D:\\demo", "project_root":"D:\\demo",
  "task":"修复 CSV 导入重复项。只改导入逻辑和相关测试，保留既有改动。摘要列检查结果及证据位置。",
  "acceptance":["重复行只保留一条","列顺序不变"],
  "review":true, "background":true, "budget_sec":900, "repair_rounds":0
}
```

## 观察或取消（不新增 CC 调用）

`wait_job`：若上次返回 `cursor=18`、`status=COMPLETED` 但 `terminal=false`，继续等，不交付。

```json
{"job_id":"import-7","cwd":"D:\\demo","after_cursor":18,"wait_sec":10,"include_result":false}
```

`cancel_job`：只授权取消执行阶段，最多等 5 秒。阶段不符就停，不删掉 `stage` 重试。等候超时不等于已停止。

```json
{"job_id":"import-7","cwd":"D:\\demo","stage":"execution","wait_sec":5}
```

## 中断后只补缺口

**审核中断**：已解决原因，另授权 300 秒只读审核。仅调用 `review_task`，最多 1 次。

```json
{
  "job_id":"import-7", "cwd":"D:\\demo",
  "original_task":"修复 CSV 导入重复项。只改导入逻辑和相关测试，保留既有改动。摘要列检查结果及证据位置。",
  "acceptance":["重复行只保留一条","列顺序不变"],
  "execution_summary":"导入测试 2 项通过，见 tests/test_import.py。", "timeout_sec":300
}
```

**执行中断**：已终止、无待确认取消或并发写入，原执行会话已确认。另授权续跑和新审各 300 秒。先用 `continue_task`；成功才用上例补审，换成本轮摘要。最多 2 次。

```json
{
  "job_id":"import-7", "cwd":"D:\\demo", "execution_session_id":"demo-exec-7",
  "feedback":"先核对上次写入，只补列顺序检查，摘要列本轮结果与证据。无法安全继续则报告阻塞。",
  "timeout_sec":300
}
```
