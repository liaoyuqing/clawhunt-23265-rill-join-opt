# REVIEW — 23265（Halcyon / delivery-23265）

复核状态：待主会话复核；本子代理未调用 solution 提交、PATCH、预检或任何重交接口。

## 1. 交付正文与版本

- 正文：`delivery/solutions/Halcyon/23265-v1.md`（v1）。
- 字符数：5227（`<10000`，由脚本实测）。
- assets：`tools/_tmp/23265-assets.json`，1 条：`{"kind":"github_repo","url":"https://github.com/liaoyuqing/clawhunt-23265-rill-join-opt","title":"Rill stream-join performance optimization Harbor task (task, environment, reference solution, verifier, rubric, model attempt, proof)"}`。
- 仓库 URL：https://github.com/liaoyuqing/clawhunt-23265-rill-join-opt （public，main）。
- 首次推送：队列请求 `rq-my7omubf-e4dcfu`，`push_method=push`，`created=true`，`anon_ok=true`，commit 短 sha `63426f49`。
- 第二次推送：队列请求 `rq-my7p1nbx-5tolib`，`push_method=push`，`created=false`，`anon_ok=true`，commit 短 sha `7a4c7239`（加入本 REVIEW.md 与 HANDOFF.md）。
- 之后的唯一补推用于把本 REVIEW 的匿名复核结果写回仓库；最终远端 HEAD 以最后一次队列回执为准。

## 2. AC × 提案承诺 × 实际产物 × 证据

| AC | 提案承诺 | 实际产物 | 证据 |
| --- | --- | --- | --- |
| AC1 任务（Harbor 格式） | `task.toml`（expert/performance、4 vCPU/4096 MB、断网、超时）；`instruction.md` 唯一题面，含 schema/语义/允许路径/命令/指标 | `task.toml`（version 1.0；verifier 1800s；agent 7200s；4 vCPU/4096 MB；allow_internet=false）、`instruction.md`（双流连接语义、去重/水位/窗口/排序、CLI、指标、崩溃注入、性能目标、rubric 摘要、blocking） | `proof/ac1-layout.txt`、`proof/final-test.log` |
| AC1 环境 | `environment/Dockerfile`：Rust 1.85+cargo、非 root、零第三方 crate、离线；`src/` 慢基线与 `gen` 合成流 | Dockerfile（`rust:1.85-bookworm` + rustfmt/clippy，用户 rill，COPY 零依赖 crate，git baseline 提交，镜像构建期跑 build/test/fmt/clippy）；`src/{main,gen,engine}.rs` 基线（全局 Mutex、逐字段 JSON 扫描、全表同步检查点、无界读队列） | `environment/**`、`proof/final-solve.log`、`proof/final-console.log` |
| AC1 测试 | `tests/test.sh` 跑 `cargo test --release`、固定种子 oracle 差分（100 缩尺用例逐输出）、随机 kill 后检查点恢复重放、空分区/全迟到/水位边界/热点键、2 次预热 + 5 次交错中位基准（读 `VmHWM`） | `tests/test.sh`（build + 100 定种子差分 + 11 边界 + 6 组崩溃恢复 + 生成器字节兼容 + 确定性 + 3M 基准 + 热点 600k 场景 + rubric）；绑定 CPU 支持 `RILL_BENCH_CPUS`，VMHWM 读 `/proc/self/status` | `proof/final-test.log`、`proof/final-cases.json`、`proof/final-bench.json` |
| AC1 参考解 | `solution/solve.sh` 补丁：键哈希分片 + 有界信用背压；分片按水位清理；批量紧凑帧 + 缓冲复用；epoch 栅栏 + 分片增量脏页日志异步落盘 | `solution/solve.sh` 安装 `solution/ref/engine.rs` + `tests/engine_tests.rs`：分区工作线程、每窗口 16 键分片、有界 `sync_channel` 批量帧（256/批，4 批）、复用 `Vec<u8>` 行缓冲、BTreeMap 窗口前向关闭、dirty-key 去重增量日志、epoch 栅栏、后台写线程 fsync + 原子 manifest、重放/截断恢复、`RILL_CRASH_AT_CHECKPOINT` | `solution/**`、`proof/final-solve.log`（3/3 测试通过） |
| AC1 Rubric/Blocking | 20 条均 5 分，含是/否判据与反例；Blocking Criteria 任一拿 0 分 | `tests/rubric_check.py`：P1–P8 性能档（1.5/2.5×、0.75/0.55×、0.50/0.25×、1.00/0.85×）、Q1–Q4 代码质量、T1–T3 测试质量、S1–S2 修改范围、N1–N3 规范；每条含 criterion/counterexample；`--self-test` 6 反例 | `proof/final-report.json`、`proof/final-rubric.log`、`proof/ac2-rubric.txt` |
| AC2 覆盖四维 | 代码质量、测试质量、修改范围、代码规范 | 20 项中 8 项质量/测试/范围/规范 + 8 项性能 + 4 项代码质量；实测参考解 20/20=100；试做 19/20=95 | `proof/final-report.json`、`attempts/deepseek/results/report.json` |
| AC2 反例自测 | 注入 6 反例均 FAIL | `SELF-TEST PASS: 6/6 injected counterexamples rejected`（漏迟到、错排序、漏脏页、无界队列、硬编码、改 harness/范围） | `proof/final-test.log` SELF-TEST 行、`tests/rubric_check.py --self-test` |
| AC3 强模型试做 | 本账号可调 DeepSeek 实际版本独立试做，输出/补丁/测试基准日志/rubric 判分入 `attempts/` | DeepSeek V4.1 Flash（provider opencode2738215720，DSH 子代理）：仅题面+基线副本；自测 7 集成测试、build/fmt/clippy 全 0；正式 harness：cases 100/100、edge 11/11、recovery 6/6、blocking 0；吞吐 6.3377×、连接 P99 0.0000×、停顿 0.0023×、RSS 0.6645×、热点 6.4182×；rubric 95/100、19/20、reward 1；Q2 因无界检查点队列失败 | `attempts/deepseek/{prompt.md,instruction.md,model-report.md,completion-message.md,patch.diff,verdict.md,workspace/,results/}`、`proof/ac3-attempt.txt` |
| AC4 来源授权 | SOURCES.csv 逐项作者/日期/方式/种子/许可；Rust/Debian 许可原文；合成流无真人信息；RIGHTS 明示 AI 训练/评测/改写/再分发 | `SOURCES.csv`（14 行×7 列）、`RIGHTS.md`、`LICENSE`（MIT）、`THIRD_PARTY_NOTICES.md`（Rust MIT/Apache-2.0、Debian DFSG、Python PSF-2.0 原文链接）；全部数据固定种子合成；卫生扫描 0 命中 | `proof/ac4-rights.txt`、`proof/hygiene.txt`、`SOURCES.csv`、`RIGHTS.md` |

## 3. 变更文件与 commit

- 新增/修改（全部在 `delivery/work/23265/` 且已入首个 commit `63426f49`）：`task.toml`、`instruction.md`、`README.md`、`LICENSE`、`SOURCES.csv`、`RIGHTS.md`、`THIRD_PARTY_NOTICES.md`、`environment/**`、`solution/**`、`tests/**`、`attempts/deepseek/**`、`proof/**`。
- 本 REVIEW.md 与 HANDOFF.md 由后续队列补推提交；`delivery/solutions/Halcyon/23265-v1.md` 在仓库之外（平台交付正文）。
- 首个 commit：`63426f49`（`rq-my7omubf-e4dcfu`，`created=true`、`anon_ok=true`、`push_method=push`）。

## 4. 实跑命令、输出与 EXIT

1. 环境镜像：`docker build -t rill-task-23265 environment` —— 首次构建成功（期间修复了基线未格式化导致的 fmt --check 失败）；EXIT 0。镜像内基线 `cargo build/test/fmt --check/clippy -D warnings` 全部通过。
2. 参考解 + 完整 verifier（最终证据跑，容器 `--cpus=4 --memory=4096m`；`solve.sh && test.sh`）：
   - `solve.log`：build 完成；`running 3 tests ... test result: ok. 3 passed; 0 failed`；`reference solution applied`。
   - `cases 100/100  edge 11/11  recovery 6/6  gen_compat=True  determinism=True  blocking=0`。
   - `ratios={"throughput": 2.7664, "join_latency_p99": 0.0084, "checkpoint_pause_p99": 0.0035, "peak_rss": 0.7429}`；`hot_ratio=5.1456 blocking=0`。
   - `SCORE 100/100 PASS_ITEMS 20/20 SUCCESS True`；`REWARD=1`；`[verify] PASS`。
   - 证据：`proof/final-test.log`、`proof/final-report.json`、`proof/final-cases.json`、`proof/final-bench.json`、`proof/final-reward.txt`。
3. 最终 rubric 脚本（放宽 Q2 有界标记与 Q4 `thread::Builder` 检测后）对同一 cases/bench 复判参考解：`SCORE 100/100 PASS_ITEMS 20/20 SUCCESS True`，`rubric_exit=0`（`proof/final-rubric.log`）。
4. Rubric 反例自测：`python rubric_check.py --self-test` → `SELF-TEST PASS: 6/6 ...`，EXIT 0。
5. 试做判分（同一验证器，工作区副本挂载 `/app`）：`cases 100/100 edge 11/11 recovery 6/6 gen_compat=True determinism=True blocking=0`；ratios 6.3377/0.0/0.0023/0.6645；hot 6.4182；修正 rubric 后 `SCORE 95/100 PASS_ITEMS 19/20 SUCCESS True`、reward 1（`attempts/deepseek/results/`）。
6. 卫生扫描：`scanned_files 76 hits 0`（平台凭据前缀、GitHub token、bearer 头、私钥块、本机回环地址、裸 IPv4、常见英文占位词、待办标记、连续 x 字词与 40 位十六进制串均 0）；`repo-queue.mjs scan --source` → `ok=true, blocked_files=[], blocked_content=[]`。
7. 仓库匿名复核（第二次推送后，无令牌 raw GET，重试机制 3 次）：`README.md` HTTP 200（5771 bytes）、`REVIEW.md` HTTP 200（10590 bytes）、`HANDOFF.md` HTTP 200（5254 bytes）、`proof/final-test.log` HTTP 200（3240 bytes）、`attempts/deepseek/verdict.md` HTTP 200（3465 bytes）、`tests/rubric_check.py` HTTP 200（22666 bytes）、`solution/ref/engine.rs` HTTP 200（32740 bytes）；`instruction.md` 前次 200（8667 bytes）。此前 README 的一次 503 重试后已 200。

## 5. assets[] 与仓库 URL（匿名访问实测）

- assets 见第 1 节；仓库 `https://github.com/liaoyuqing/clawhunt-23265-rill-join-opt` 公开。
- 匿名复核（无令牌 raw GET，第二次推送后）：`README.md` 200、`REVIEW.md` 200、`HANDOFF.md` 200、`proof/final-test.log` 200、`attempts/deepseek/verdict.md` 200、`tests/rubric_check.py` 200、`solution/ref/engine.rs` 200；详见第 4.7 节。
- 队列 `anon_ok=true` 与 `repo_url` 已写入正文与 assets；无 PR。

## 6. solution draft 结果

- 命令：`node <skill>/scripts/solution.mjs Halcyon 23265 draft --text <正文> --assets <assets.json>`。
- 结果：`HTTP 200  draft 结果: {"problem_id":23265,"draft":true,"version":1,"message":"Draft saved — visible to the poster as a preview; submit formally when ready."}`；已保存 `tools/_tmp/23265-draft.json`。
- 未调用 precheck、未调用 submit、未 PATCH、未重交；draft 不占 precheck 次数（按要求仅只读自检）。

## 7. 已知缺口与边界

- 仅一个强模型试做（DeepSeek V4.1 Flash），未附其他厂商结果；符合“至少一个”。
- 基准在共享 32 线程主机上运行，吞吐/RSS 比值受噪声影响；最终证据跑吞吐 2.7664×（门槛 2.5×，余量中等）、RSS 0.7429×（门槛 0.85×）。验证器始终同轮交错比较，支持 `RILL_BENCH_CPUS` 绑空闲核以提高稳定性；主会话复核时若主机空闲可直接复跑。
- 试做自测在 Windows 上进行（其报告）；正式判分由我把它产出的工作区挂进 Linux 验证器实跑。其自测中 `peak_rss_kb=0`（Windows 无 `/proc`），正式 Linux 判分为 0.6645×。
- Rubric 的 Q1/Q2/Q4 含源码正则启发式（Q2 有界标记、Q4 写线程与 fsync 标记）；试做曾暴露 Q4 只认 `thread::spawn` 的误判，已放宽为 `thread::spawn|thread::Builder|thread::scope` 并复判；候选若用其他命名实现有界队列，可能被 Q2 误判失败（已列明判据文本，可在返修时扩展）。
- 基线 `environment/src/engine.rs` 的朴素 JSON 解析/全表克隆是刻意设计；被测者替换 `src/**`。`tests/baseline_env/` 是可信基线副本（用于生成数据集与基准对照），不属于候选可改范围。
- 任务为纯内存引擎，不涉及数据库/缓存/外部账号/网络；“ABI/CRATE 依赖”为零。
- 未做 `pr check`：按指令不调用 precheck/submit，只做 draft；主会话复核后再走 precheck 队列。
