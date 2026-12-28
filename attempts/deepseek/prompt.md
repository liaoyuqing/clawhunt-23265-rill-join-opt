# Independent model attempt - delegation prompt

- Model: deepseek-v4.1-flash (provider opencode2738215720), DSH subagent `deepseek-attempt`.
- Date: 2026-12-28 (Asia/Shanghai).
- Isolation: the subagent was given only `instruction.md`, `task.toml` and a copy of the baseline crate at `tools/_tmp/attempt-deepseek/app` (git baseline commit `3f82bce`). It was instructed not to read `delivery/work/23265/solution`, `tests`, `proof` or any other directory, not to use the network and not to call platform APIs.
- The baseline copy was the same implementation as `environment/` (naive single-worker engine with unbounded reader queue and full-state synchronous checkpoints), before the baseline parser was changed; semantics were identical.

## Prompt sent to the subagent

```
你是一次独立的模型试做（用于 ClawHunt 订单 #23265 的 Harbor 题包「主流强模型试做结果」）。请在没有任何参考解的情况下，仅依据题面完成优化。

工作区（唯一允许修改的目录）：E:\AI接单\Clawhunt-5\tools\_tmp\attempt-deepseek\app
题面（务必完整阅读并按它执行）：E:\AI接单\Clawhunt-5\tools\_tmp\attempt-deepseek\instruction.md
报告输出路径：E:\AI接单\Clawhunt-5\tools\_tmp\attempt-deepseek\model-report.md

严格隔离规则：只能读取和写入上述目录与报告文件。禁止读取 E:\AI接单 下其他任何目录（尤其禁止查看 delivery\work\23265\solution、tests、proof 等），禁止联网搜索本题答案，禁止安装新依赖。不要调用任何 ClawHunt 平台接口。

环境提示：Windows 主机，cargo/rustc 在 $env:USERPROFILE\.cargo\bin（如 PATH 中没有请自行加上）。构建/测试请用 cargo build --release、cargo test --release、cargo fmt --check、cargo clippy -- -D warnings（若本机缺少 rustfmt/clippy 组件，可尝试 rustup component add；若确实不可用，在报告里如实说明）。工作区已在 git 的 baseline 提交上，完成后再提交与否都可以。

任务：在 4 vCPU/4GB、离线、零外部依赖的约束下优化 Rust 双流连接引擎 Rill。保持题面全部语义与 CLI 兼容；目标为吞吐≥2.5×基线、连接 P99≤0.55×、检查点停顿 P99≤0.25×、峰值 RSS≤0.85×（基线就在工作区里，可自行生成数据做前后对比），并满足题面的 Rubric 要求（含至少 3 个测试名分别含 checkpoint / recover|crash / backpressure|bounded|queue；src/ 生产代码不得含 unwrap/expect/panic!/todo!/unimplemented!/unreachable!；cargo fmt 与 clippy 干净；零依赖；只改允许路径）。

请在合理预算内尽量完成实现并真实运行 cargo build/test/clippy/fmt 与一次小规模基准（例如 20 万到 100 万条事件，记录优化前后数字）。不要修改 instruction.md、task.toml 或工作区之外的文件。

最终交付：
1. 修改后的 E:\AI接单\Clawhunt-5\tools\_tmp\attempt-deepseek\app（保留在磁盘上）；
2. E:\AI接单\Clawhunt-5\tools\_tmp\attempt-deepseek\model-report.md：包含你的思路、改动文件清单、实际运行的命令与关键输出（构建/测试/格式/静态检查/基准数字）、以及你认为的不足；
3. 在报告开头写一行 Model: deepseek-v4.1-flash（opencode2738215720）。
完成后用简短中文回复你做了什么、测试结果、基准数字和报告路径。
```

## Follow-up steering

After roughly 30 minutes the model was asked to wrap up: stop further large benchmarks, make sure the workspace builds, write the report, and reply, even if the full performance targets were not reached.
