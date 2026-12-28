# REQUIREMENT — 23265

- 标题：[客户代发] B6 Performance Optimization·流处理引擎·专家·#14252（平台托管 $113）
- 订单金额：84.37 USD（平台托管；托管金额 84.37，状态 funded）
- 截止时间：2026-12-31T10:38:07.725127
- 指派截止：2026-12-31T10:38:07.725127
- 类别：backend
- 难度：expert
- 托管：escrowed / funded / funded=true
- 交付渠道：platform_only；仓库可见性：public；仓库访问：none；交付工作区状态：none
- 当前交付版本：0；最新交付状态：；返修次数：0/3
- 轮次/身份：Halcyon / round=20261229-012852 / source=central-feed / scannedAt=2026-12-28T17:34:19.664Z / expiresAt=2026-12-29T05:34:19.664Z
- 买方消息数：0；我方消息数：0；买方待回：false

## 标题（原文）

[客户代发] B6 Performance Optimization·流处理引擎·专家·#14252（平台托管 $113）

## 完整 description（原文）

【说明】本单由平台方代客户发布，是该数据采集需求的一个具体子项：一单交一件/一题。客户按下方标准逐件验收；预算在中标后由平台托管结算。

【需求】分布广、质量高的高难代码任务（Performance Optimization）。
【本单领域】流处理引擎；难度：专家（高难）。
【每题须含】任务、环境、参考解，以及完备 Rubric 与 Blocking Criteria；格式推荐 Harbor。
【须附】主流强模型的试做结果（输出与判分）。

【权利与合规】素材、代码、成品来源可追溯，授权覆盖 AI 模型训练与评测并允许改写加工；不得含真实生产数据、有效凭证、个人隐私或无权对外交付的第三方内容；开源或购买素材须附来源与许可证。

【竞标请提供】1. 相关作品或过往项目；2. 拟交付选题一句话；3. 预计交付时间；4. 素材与代码来源说明。

## acceptance_criteria（逐条原文）

1. 一道完整的「流处理引擎·Performance Optimization」题：任务、环境、参考解、Rubric、Blocking Criteria 齐全。
2. Rubric 准确可执行，覆盖代码质量、测试质量、修改范围、代码规范。
3. 附至少一个主流强模型试做结果。
4. 附来源与授权说明。

## 其他快照原文

- acceptance_examples: []
- reference_price(分): 11300
- hand_in_window_hours: 72
- status: in_progress
- source_type: manual
- submitter: {"id":1901734399,"username":"bobo"}
- 最近消息: []

## 交回要求

- 不得自行调用 solution 提交、PATCH 或重交接口；交回主会话复核后由主会话提交。
- 建仓/补推只走 repo-queue.mjs enqueue（--source delivery\work\23265 --branch main，不加 --wait），禁止直接 GitHub API / 并发推送。
- 交付正文先写 delivery\solutions\Halcyon\23265-v1.md；交回前写 delivery\work\23265\REVIEW.md，含逐 AC 对照、真实命令输出、assets、匿名仓库复核与已知缺口。