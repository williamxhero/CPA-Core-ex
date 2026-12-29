<img align="right" src="./ex-badge.svg" alt="EX fork" width="76" />

# CPA-Core-ex

[CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) 的增强版。多个账号提供同一个模型时，Core 负责选择可用凭证、处理上游限流，并在流式回答中断时尝试恢复。管理员可以用请求 ID 查看选路过程和停止重试的原因。

[基础用法（中文）](README_CN.md) · [配置示例](config.example.yaml) · [管理面板](https://github.com/williamxhero/CPA-Manager-Plus-ex) · [用量与成本](https://github.com/williamxhero/CPA-Usage-Keeper-ex)

**Codex 对话恢复**　从 `8.1.27+1.23.0` 起，网关返回 `upstream_unavailable` 并提示“对话上下文校验失败”时，Core 会在安全条件下移除请求副本中的推理密文并重发一次。若仍被同类错误拒绝，则尝试其他合格接入。见 [#240](https://github.com/williamxhero/CPA/issues/240)。

## Chat 长请求诊断

从 `8.1.27+1.19.0` 起，`requests.internal-streaming.mode` 默认 `auto`。客户端仍可发送非流式请求。Core 根据实际协议和请求内容选择可无损聚合的路径，客户端收到一份完整响应。未知接入和不兼容请求沿用原路径。原生流式照常逐段交付。

在管理面板的内部流式设置中可查看选路原因、用量和兼容记录，按接入关闭或排除模型。全局 `off` 停止新增聚合。兼容记录默认保留 24 小时，过期后随下一次正常请求复核。仅在执行前明确拒绝新增字段且重放安全、预算允许时，同一路线可切回一次。见 [#225](https://github.com/williamxhero/CPA/issues/225)。

`requests.nonstream-chat-keepalive-interval` 以秒为单位，默认 0。启用后，非流式 Chat 等待期间可写入 JSON 前导空白。客户端可通过 `X-Request-ID` 关联 `nonstream_chat` 与每次 `nonstream_upstream`，原生流对应 `stream_upstream`。阶段缺失记为 -1。心跳不计为模型输出，不增加尝试次数。

保活已经提交 HTTP 200 时仍须检查 JSON 的 `error`、`error.http_status` 和可选的 `error.retry_after`。依赖原始 HTTP 状态及响应头的客户端应关闭 Chat 与通用非流式保活。对 `finish_reason=length` 单独检查截断，即使正文为空也不能直接重发。详见 [#224](https://github.com/williamxhero/CPA/issues/224)。

## 上游要求等一分钟，该等还是换号？

假设凭证 A 遇到瞬时故障，返回 `Retry-After: 60`。默认换号阈值是 **30 秒**。如果凭证 B 能立即处理同一请求，Core 会直接换到 B。只有 A 可用时，下一次尝试仍须等满 60 秒。如果把阈值也调到 60 秒，这次等待刚好等于阈值，不会触发提前换号。

在 `config.yaml` 已有的 `routing.retry` 下调整这些选项。它们分别控制一次请求能尝试几轮、每轮能试多少个凭证，以及什么时候等待。

| 配置项 | 用法 |
| --- | --- |
| `retry-after-switch-threshold` | 正数等待时间**超过**此值才提前换号。默认 30 秒，设为 0 或负数关闭这项策略。 |
| `min-retry-interval` | 同凭证有正数 `Retry-After` 时只等上游指定的时长。没有有效提示且启用冷却时才使用本地间隔，默认 0 秒。换凭证不加这段等待。 |
| `provider-transient-retries` | 同一把 API Key 或同一认证 ID 的额外尝试次数。默认 6 次，设为 0 时首次瞬时失败就尝试换号。同一提供商下的两把密钥分开计数。 |
| `max-retry-credentials` | 每轮最多尝试多少个不同凭证。0 表示不限制。 |
| `request-retry` | 首轮之后的追加轮数。0 只跑首轮，正数限定追加轮数，-1 允许可恢复故障持续重试。取消请求或到达调用方期限仍会停止。 |

## 流式回答中断后会发生什么

Chat Completions 和 Responses 流中途断开时，Core 会根据已发给客户端的内容选择恢复方式。恢复仍受请求的重试次数、可用凭证和重放安全检查约束。请求可能执行上游托管工具或被标记为不可安全重放时，Core 不会自动重发。

| 中断时客户端已收到的内容 | Core 的处理 | 路由记录中的 `midstream_recovery_mode` |
| --- | --- | --- |
| 部分回答正文 | 带上已输出的正文请求续写，过滤续写开头与原文重合的部分 | `text_continue` |
| 未完成的工具调用 | 重发原始请求，避免把残缺的工具参数当成正文续写 | `tool_resend` |
| 只有推理片段，没有可续写的正文 | 用原始请求重新尝试 | `original_resend` |

恢复期间可通过 SSE 注释心跳保持连接。若最终仍失败，用响应头 `X-Request-ID` 的值替换下方的 `:id`，通过已鉴权的管理接口查询路由记录。

```text
GET /v8/management/observability/routing/:id
```

先看候选凭证为什么被排除、实际发送了几次，再看恢复模式和等待原因。服务日志中的 `stream_recovery_stop` 会记录 `stop_reason`、尝试次数和状态码，便于区分客户端取消与上游最终失败。

## 同一模型有多个接入时怎么试用统一调度

默认关闭。先把下面的模型名和调用方改成实际值，合并到已有的 `routing` 节点。`shadow` 只比较选路结果，不额外发送推理请求或占用名额。确认符合预期后，再改成 `enforce`。

```yaml
routing:
  provider-scheduling:
    mode: shadow
    models: ["example-model"]
    callers: ["example-caller"]
```

同时填写两张名单时，请求须同时匹配。省略其中一项会放开该维度。生效范围内优先使用可立即发送的合格路线。某一路线被目录或模型规则拒绝时，其他路线仍可参与。

- **没有可走的路线**。请求尚未发出且没有合格路线时，返回 `503/no_available_route`。已经停止派单的路线不会收到探测请求。
- **路线暂时繁忙或处于冷却期**。启用 `enforce` 且命中范围的 `/v1/chat/completions` 和 `/v1/responses` HTTP SSE 请求可在重试预算内等待恢复。这项等待策略不覆盖 WebSocket 请求。等待期间不占推理名额，没有等待者时不会主动发起推理。旧配置 `persistent-retry-models` 不再控制是否启用。
- **本地等待容量已满**。新等待请求收到 `503/local_backpressure`。排查等待队列和并发量，避免将这类错误误判为凭证全部失效。

## 凭证、协议与用量

- **额度保护按范围生效**。Core 按当前凭证和模型范围识别原生额度耗尽，例如 Codex 周窗口、Qwen Coding Plan 月窗口。只有同一范围的新额度证据能解除对应暂停，其他暂停和人工停用仍保留。凭证被替换后，旧身份不能继续更新额度或模型目录。
- **模型与协议兼容**。Chat Completions 与 Responses 之间可传递工具结果、图像和推理参数。官方模型需要 `max_completion_tokens` 时，Core 会转换旧的 `max_tokens` 参数。模型清单刷新失败时保留上次有效结果。
- **用量可追溯**。记录最终发送的推理强度，未指定时使用 `auto`，显式 `none` 单独保留。订阅和 HTTP 轮询可同时接收用量记录。

> **升级前检查旧暂停记录**。主干已停用付费余额驱动的自动启停。升级会保留历史回执、门禁和 `auto-held` 标记。曾依靠正余额绕过暂停的接入可能重新被拦截，请逐条核对，避免直接修改签名账本。

<details>
<summary>维护与验证</summary>

Go 版本要求见 [go.mod](go.mod)。在仓库根目录执行 `go test ./...`，再用 `go build -o cli-proxy-api.exe ./cmd/server` 构建。项目的 Windows 部署使用 [CPA 的 Core 部署脚本](https://github.com/williamxhero/CPA/blob/main/ops/deploy-local-cpa-core.ps1)，替换前备份，就绪检查失败自动回退。

</details>

<details>
<summary>功能记录与相关议题</summary>

- 流式中断后续写与重发 · [CPA #192](https://github.com/williamxhero/CPA/issues/192)、[CPA #198](https://github.com/williamxhero/CPA/issues/198)
- 同凭证冷却与长等待换号 · [CPA #201](https://github.com/williamxhero/CPA/issues/201)、[CPA #206](https://github.com/williamxhero/CPA/issues/206)
- 资源目录与身份围栏 · [#23](https://github.com/williamxhero/CPA-Core-ex/issues/23)
- 官方 OpenAI 路由与模型参数兼容 · [#24](https://github.com/williamxhero/CPA-Core-ex/issues/24)
- reasoning effort 可追溯用量 · [#25](https://github.com/williamxhero/CPA-Core-ex/issues/25)
- 容量错误与未完成流的内部恢复 · [#1](https://github.com/williamxhero/CPA-Core-ex/issues/1)、[#26](https://github.com/williamxhero/CPA-Core-ex/issues/26)、[#27](https://github.com/williamxhero/CPA-Core-ex/issues/27)、[#29](https://github.com/williamxhero/CPA-Core-ex/issues/29)
- 请求重试轮次 · [CPA #156](https://github.com/williamxhero/CPA/issues/156)、[CPA #120](https://github.com/williamxhero/CPA/issues/120)
- 同模型统一选路和快返 · [CPA #59](https://github.com/williamxhero/CPA/issues/59)
- 额度耗尽前的既有回退 · [#22](https://github.com/williamxhero/CPA-Core-ex/issues/22)、[#28](https://github.com/williamxhero/CPA-Core-ex/issues/28)

</details>

本项目采用 [MIT 许可证](LICENSE)。
