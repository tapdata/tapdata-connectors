# Kafka 增强连接器

## 数值类型输出规则（Attunity 兼容）

目标节点结构模式为「标准JSON结构」时，节点配置中出现「数值类型输出规则」。

- **默认规则**：保持原有输出，定点数为 JSON 数字。
- **Attunity 兼容**：按 Qlik Replicate（Attunity）的 JSON 约定输出，供既有下游直接消费。

### 类型映射

| 源字段类型 | JSON 类型 | 输出要求 |
|---|---|---|
| TINYINT / SMALLINT / INT / BIGINT | 数字 | 保留整数原值，不加引号，不经浮点中转 |
| DECIMAL(p,s) / NUMERIC(p,s) | 字符串 | 按源 scale 保留小数位与尾零，禁用科学计数法，不允许隐式舍入 |
| MONEY / SMALLMONEY | 字符串 | 分别按 (19,4)、(10,4) 输出 |
| REAL / FLOAT | 数字 | 按 Attunity 声明精度输出：REAL 7 位、FLOAT 14 位有效数字，不加引号 |
| BIT | 布尔 | 保持 true/false |
| 文本 / 日期 / 二进制 | 原类型 | 数字形态的文本仍为字符串（如 `"0042"`） |
| 显式 NULL | `null` | 不输出字符串 `"null"` |
| 事件中缺失的列 | 不出现 | 不补成 null |

### 兼容性影响

- 启用后定点/货币字段变为字符串，下游消费者必须按字符串解析；未适配的消费者会解析失败。
- 只影响启用后写出的消息；历史消息不重写，同一 Topic 可能同时存在两种类型。
- 未开启的任务、其他结构模式（STANDARD/CANAL/DEBEZIUM/FLINK_CDC/CUSTOM 等）行为不变。

### 切换与回退

1. 将任务复制到隔离 Topic，用真实下游消费者验证；
2. 停止任务，修改「数值类型输出规则」，保存并恢复运行；
3. 记录切换位点（Kafka offset），便于对账；
4. 回退：切回「默认规则」并恢复运行，新消息恢复数字形态。

### 异常处理

以下情况该条记录会被拒绝并进入既有写入错误流程（其余记录继续），错误信息包含任务、表、字段、源类型、精度、小数位与原因，**不包含业务值**：

- 定点列缺少必要的源类型元数据（pureDataType / precision / scale）；
- 值的类型与列模型冲突（例如定点列收到字符串或浮点值）；
- 值的小数位超过源 scale，需要舍入；
- 整数位超过精度允许范围。

每个「表 + 模型版本」会输出一条规则匹配记录：

```
[attunity-number-rule] task=... {"table":"orders","model":"...","rules":[{"field":"amount","pureDataType":"money","precision":19,"scale":4,"action":"STRING"}]}
```
