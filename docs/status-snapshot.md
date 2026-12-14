# 额度快照 API

额度快照通过 CPAMP 汇总 Codex 账号、额度、冷却、近期请求和价格。只使用调度器时可以不配置；未配置的快照接口返回 `503`。

## 调用方与权限

适用于外部客户端、状态面板或服务端程序，一次调用取得多类额度和用量信息。该接口只读，不提供探针启停、账号调度设置或任意账号查询；这些控制能力使用 [Management API](scheduler.md#management-api)。浏览器网页不能直接凭令牌跨域读取，建议通过自己的后端接入。

## 配置

配置文件默认位于 CPA 服务用户的 `~/.config/CLIProxyAPI/cpa-quota/config.json`。也可用 `CPA_QUOTA_CONFIG` 指定绝对路径。容器内路径以容器中的服务用户为准。

以下是合成示例，请替换地址、路径和客户端 Key 哈希：

```json
{
  "manager_url": "http://127.0.0.1:8090",
  "manager_key_file": "/absolute/private/cpamp-admin",
  "read_token_file": "/absolute/private/snapshot-token",
  "client_key_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "sync_quota_snapshots": false,
  "estimate_state_file": "/absolute/private/estimate-references.json"
}
```

| 字段                   | 用途                                                                    |
| ---------------------- | ----------------------------------------------------------------------- |
| `manager_url`          | CPAMP 地址。使用有效 HTTPS；HTTP 只允许数字回环地址，例如 `127.0.0.1`。 |
| `manager_key_file`     | 保存 CPAMP 管理 Key 的私有文件。                                        |
| `read_token_file`      | 保存独立随机只读令牌的私有文件，不能与管理 Key 相同。                   |
| `client_key_sha256`    | 需要汇总近期请求的 CPA 客户端 API Key 的 SHA-256，小写十六进制。        |
| `sync_quota_snapshots` | 默认关闭。既有配置开启时保留本地周期费用参考，读取额度不会向 CPAMP 写入观测。        |
| `estimate_state_file`  | 可选的匿名总量参考文件；只有开启同步时才写入。                          |

配置文件和两个密钥文件必须是服务用户或 root 所有的普通文件，权限设为 `0600`，不能使用符号链接；父目录也应由服务用户控制。密钥只放文件中，不写进 URL、启动参数或日志。修改配置后重新加载插件或重启 CPA；无效配置会撤销旧读取授权。

CPAMP 需提供账号、模型、额度快照、冷却、价格、近期请求和周期费用接口。数据依赖详见源码 `internal/status/`；缺失数据按分区报错，不补造额度或金额。

## 读取

```http
GET /v0/resource/plugins/cpa-quota/snapshot
Authorization: Bearer <snapshot-read-token>
```

每次请求使用 `Authorization: Bearer <snapshot-read-token>`，令牌由服务端配置的 `read_token_file` 提供。

普通读取支持 `?cached=1`，纯只读不触发上游查询；手动刷新使用 `?cached=1&refresh=1` 仅对调度器已确认的当前活跃名册触发受 30 秒最小间隔节流、单飞合并和 8 秒限时保护的只读上游额度查询（`GET`），同时重读服务端状态——绝不触发名册发布、轮换或写回宿主 OAuth 凭据、绝不写入探针待检状态或发送新周期激活探针（`POST`）、绝不向 CPAMP 写入快照或提交冷却恢复写操作，管理权限边界不变。旧请求形式同样只读。接受这两个参数，不接受客户端指定账号、地址或历史范围。响应禁止缓存，并拒绝带浏览器 `Origin` 的请求；适合服务端或原生客户端读取。

外层响应为 `served_at_ms` 和 `snapshot`。快照版本为 `schema_version: 2`，主要分区：

| 分区        | 内容                                                                    |
| ----------- | ----------------------------------------------------------------------- |
| `accounts`  | 匿名账号 ID、遮罩邮箱、状态、模型、主额度窗口及可选周期估值。           |
| `cooldowns` | 账号冷却原因及恢复时间。                                                |
| `recent`    | 绑定客户端最近 24 小时内至多 100 条请求；`truncated` 表示仍有更多数据。 |
| `prices`    | CPAMP 模型价格及阶梯规则。                                              |

各分区带 `observed_at_ms`、`stale`、`error` 和 `data`。未知数据为 null 或明确错误，不能当成零；`served_at_ms` 也不能当作额度更新时间。完整结果缓存最多 60 秒，不完整结果最多 5 秒；并发读取复用同一次采集。手动刷新绕过已完成的聚合缓存，同轮在途请求仍共用结果。

额度来自调度器的最近成功观测及 CPAMP 已保存的主额度窗口，按账号归属匹配并保留实际观测时间。缺少有效观测时返回缺失或过期状态，由原自动更新机制继续采集。普通读取（`?cached=1`）不会触发上游查询、探针或额度写入；手动刷新（`?cached=1&refresh=1`）仅在节流窗口外对调度器已确认的当前活跃名册触发受 30 秒节流、单飞合并与 8 秒限时保护的只读上游额度查询（`GET`），绝不触发名册发布、轮换或写回宿主 OAuth 凭据、绝不写入探针待检状态或发送新周期激活探针（`POST`）、绝不向 CPAMP 写入快照或提交冷却恢复写操作。

额度范围固定为 `codex_main`，不覆盖 Spark 独立额度。周期费用依据 CPAMP 同账号、同窗口的计价记录估算；它不是现金余额或实测套餐容量。缺价时可能偏低，数据不足则不输出总量估值。近期请求只用于即时展示，不能代替完整历史账本。

### 最近请求的匿名线路

`recent.data.routing` 是可选的版本 1 扩展。外层快照仍为版本 2。客户端先核对 `client_scope`，再按当前连接、模型和时间使用证据。`revision` 仅标识本次插件配置代次，`since_ms` 是其起点。重载前的请求可供回顾。读取缓存、刷新账号窗口和其他模型的成功都不能让这类请求变成新的恢复证据。

`coverage: "observed"` 表示只看到页面上的真实尝试。即使 `recent.truncated=false`、管理端用量覆盖完整或订阅清单为空，也无法推出所有获准线路均不可用。若要证明整个模型无路可走，需由 CPA 明确拒绝本次完整路由，或由管理端另行提供同一客户端、模型、配置修订下的完整候选状态、观测时间和有效期。现有只读接口不触发新业务请求。

`recent.data.rows[].route` 仅对已知 Codex 请求提供。上游的 `auth_index` 只在服务端参与按客户端和类型隔离的 HMAC 计算。返回的 `line` 为 16 位十六进制匿名代号，和配置顺序及优先级无关。类型或标识缺失时不生成代号。

| 字段 | 语义 |
| --- | --- |
| `kind` | `api_key`、`subscription` 或 `unknown` |
| `reason` | 失败时单列 `billing_exhausted`、`subscription_exhausted`、`rate_limited` 等固定枚举。仅凭普通 429 无法确认余额。旧字段 `failure_reason` 继续提供原有分类。 |
| `http_status` | 管理端明确提供的外层状态，可缺省。行内 `failure_status_code` 保留流中业务终态，例如外层 200、终态 429。 |

同一匿名请求 `id` 可有多条尝试。用量行逐条保留原始计量事实。展示业务结果时，先在同一模型、会话与请求内归并，再按真实成功终态显示一次。页面截断、无可用标识或关联冲突时保留未知。某条线路的成功不能解除另一条线路的限制。

## 常见返回

- `401`：读取令牌缺失或不匹配。
- `403`：请求包含浏览器 Origin。
- `400`：请求方法、路径、正文或查询参数不受支持。
- `409`：读取期间配置发生变化，应按当前配置重新读取。
- `503`：配置缺失、无效或密钥文件不可读。

读取令牌只允许读取快照，不授予调度设置、账号修改或额度激活权限。管理功能仍由 CPA 管理 Key 保护。
