# 推荐列表读取诊断

GET /api/v1/proactive/recommendations 按原有顺序读取推荐和设备领取状态，只有两次读取都成功才返回 200。正常空列表保留原有 JSON 表达。刷新不会调用领取、确认或投递接口。

- 未授权请求走原有鉴权逻辑，未通过时不会访问数据库。
- 请求取消返回 408，截止时间耗尽返回 504。客户端已经断开时可能收不到响应。
- 存储不可用或明确的 SQLite 繁忙返回 503。其他读取失败返回 500，响应中省略底层错误文本。
- 仅当驱动在 50 毫秒内返回类型明确的 SQLITE_BUSY 时，等待 10 毫秒并只重试失败的读取一次。两阶段共享一次预算，受原请求取消和截止时间控制。已耗时较长的数据库等待不会叠加重试。

在现有 Prometheus 指标入口查看以下累计量。所有指标以当前服务进程为范围，不含查询参数、原始错误、用户、设备或推荐标识。

| 指标 | 含义 |
| --- | --- |
| luckyagent_recommendation_list_requests_total | 按 status、stage、reason 统计终态。求和得到全部列表 GET，包括鉴权和限流拒绝。 |
| luckyagent_recommendation_list_duration_seconds_total | 相同分类下的累计请求耗时，单位为秒。 |
| luckyagent_recommendation_list_retries_total | 按发起重试的阶段统计额外读取次数。 |
| luckyagent_recommendation_list_recoveries_total | 一次或多次存储失败后首次成功的次数。取消和鉴权失败不会创建或结束故障段。 |

recommendations 表示读取推荐，claims 表示读取领取状态。该分组只能定位安装此版本后的请求，历史 500 的具体原因仍需独立证据。
