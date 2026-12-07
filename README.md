# Mirro-Ex

[![GitHub stars](https://img.shields.io/github/stars/cooronx/mirro-ex?style=social)](https://github.com/cooronx/mirro-ex/stargazers)
[![Rust](https://img.shields.io/badge/Rust-1.85%2B-orange?logo=rust)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/github/license/cooronx/mirro-ex)](LICENSE)

Mirro-Ex 是一个面向沪深市场的 L2 行情回放与模拟交易系统。

支持订单簿重建，模拟用户撮合，为行情回放，拆单，t0等研究工作提供了一个模拟交易所（而不是纯k线模拟）的回测平台

![alt text](docs/image-1.png)

![alt text](docs/image-2.png)

![alt text](docs/image.png)

## 功能特性

- 从 ClickHouse 读取沪深逐笔委托与成交数据。
- 按交易日、时间区间、证券代码列表和倍速控制行情回放。
- 支持回放启动、暂停、恢复、停止和状态查询。
- 使用多 worker 重建不同证券的订单簿。
- 将订单簿快照按交易日和证券代码导出为 Parquet。
- 提供 Web UI，用于回放控制、行情展示、账户、下单、撤单、订单和持仓查看。
- 使用 SQLite 维护模拟账户、订单、成交、持仓、资金冻结和持仓冻结。
- 可以使用python来执行程序化交易，方便用于进行拆单的测试

## 路线图

- [√] ClickHouse L2 行情读取。
- [√] 可控倍速的行情回放。
- [√] 多 worker 订单簿重建。
- [√] Parquet 盘口快照导出。
- [√] Web UI 回放控制和行情展示。
- [√] 模拟账户、限价单、撤单、成交、资金和持仓结算。
- [√] 将 NATS 实时发布接入主回放快照路径。
- [√] 增加成交明细查询 API 和前端成交列表。
- [ ] 完善回放结果校验、性能测试和 benchmark。
- [ ] 补充更完整的部署文档和数据导入示例。

## 项目文档

- [撮合流程说明](docs/matching_flow.md)
- [核心数据结构说明](docs/struct.md)

## 快速开始

### 依赖

- Rust 1.85 或更高版本。
- Node.js 20 或更高版本，建议搭配 npm。
- ClickHouse，用于存放 L2 行情源数据。
- NATS Server，可选；当前不是主数据路径。
- Python 3.9 或更高版本。
- Hugging Face CLI，用于下载项目样例数据。

### 安装

克隆仓库：

```bash
git clone https://github.com/cooronx/mirro-ex.git
cd mirro-ex
```

安装前端依赖：

```bash
cd webui
npm install
cd ..
```

安装 Hugging Face CLI：

```bash
python -m pip install -U "huggingface_hub[cli]"
```

安装clickhouse
```bash
curl https://clickhouse.com/ | sh
```

准备本地配置：

```bash
cp config/conf.toml.example config/conf.toml
```

然后按本机环境修改 `config/conf.toml`：

- `[db]`：ClickHouse 地址、账号、密码和数据库名。
- `[db.tables]`：逐笔委托、逐笔成交等表名。
- `[db.schema]`：ClickHouse schema、SQLite schema 和本地交易库路径。
- `[replay]`：worker 数、批大小、盘口深度和 snapshot parquet 输出目录。
- `[web]`：后端监听地址和端口，默认是 `127.0.0.1:5800`。

### 直接读取 cquote（无需复制数据）

在 `config/conf.toml` 中配置 ClickHouse HTTP 地址和只读账号，并修改以下配置：

```toml
[db]
source = "cquote"
url = "http://<ClickHouse主机>:<HTTP端口>"
user = "<只读账号>"
password = "<密码>"
database = "cquote"
pool_size = 5

[db.tables]
sh_order = "L2_shorder_distributed"
sz_order = "L2_order_distributed"
transaction = "L2_transaction_distributed"
```

表名可以按实际数据源调整（例如使用 `_rt_distributed` 表）。程序在查询时适配沪深委托与成交字段，
将筛选代码 `600410.XSHG` / `000651.XSHE` 转成原始的 `SH600410` / `SZ000651`，
读出后统一恢复为 `.XSHG` / `.XSHE` 格式。回放界面继续使用统一代码格式。
价格仍按 `10000` 倍整数处理，数量转换为整数股。

`cquote` 模式自动跳过 ClickHouse 建表，仅执行行情读取；本地 SQLite 模拟交易库仍正常初始化。
`local` 模式保持原有行为，也可通过 `[db.schema] initialize_market_schema = false` 跳过行情建表。
其他配置沿用示例文件；无需运行行情迁移或导入脚本。若不需要导出盘口 Parquet，
将 `[replay] write_snapshot_parquet` 设为 `false`。

配置完成后，可运行只读连通性测试，验证三类数据的范围查询、批量读取和代码转换：

```bash
cargo test reads_cquote_orders_and_transactions -- --ignored
```

测试默认读取 `2026-05-12` 的 `600410.XSHG`、`000651.XSHE` 在 09:30–09:31 的数据；
可用环境变量 `CQUOTE_TEST_DAY=YYYY-MM-DD` 指定这两个标的均有数据的交易日。

### 逐事件导出挂单簿

2021-01-01 至 2022-07-31 的深市可转债（123/127/128 开头）非上市首日回放，
会使用当日前收盘价建立开盘有效竞价范围，再随成交价更新参考价。
超范围订单暂存，不进入可见档位；进入范围后激活，暂存期间的撤单和成交引用仍处理。
已经激活的订单保留在可见簿中，不因参考价变化而反复移出。
cquote 默认从 `L1_report_distributed` 读取前收盘价；可通过 `[db.tables] l1_snapshot`
指定兼容表。缺失前收盘价时回放报错，不会退回无价格范围的合成。
本次历史规则适配不覆盖上市首日发行价规则，也不能替代 2022-08-01 起的新规则实现。

严格逐事件导出挂单簿时，设置 `[replay] write_snapshot_parquet = true`、
`snapshot_parquet_raw_book = true`、`snapshot_depth = 10`。
此时每条委托、成交或撤单处理后导出一行十档盘口，集合竞价也保留挂单簿；
不足十档的位置为 null，同一毫秒内的多条事件保留多行。`ts` 为 Unix 毫秒时间戳，
价格为元，数量沿用数据源单位。委托先到、对应成交随后到的事件中间态可能短暂交叉，
不能将每一行等同于稳定的交易所快照。输出文件为 `<snapshot_parquet_dir>/<交易日>/<标的>.parquet`。
若要包含全天原始事件，可将回放时间设为 `00:00:00.000` 至 `23:59:59.999`，关闭跳过盘中休息。
默认 `snapshot_parquet_raw_book = false` 沿用展示快照口径。

### 下载样例数据

Mirro-Ex 的可运行样例数据放在 Hugging Face 数据集 [cooronxon/AShareTickData](https://huggingface.co/datasets/cooronxon/AShareTickData/tree/main)。

下载到本地：

```bash
hf download cooronxon/AShareTickData \
  --repo-type dataset \
  --local-dir data/AShareTickData
```

数据集包含 2026-05-06 至 2026-05-29 之间的 18 个交易日，覆盖 6 个标的：

- `000651.XSHE`
- `001896.XSHE`
- `300274.XSHE`
- `600410.XSHG`
- `600900.XSHG`
- `601899.XSHG`

目录结构：

```text
data/AShareTickData/
├── TickData/
│   ├── SHOrder.parquet
│   ├── SZOrder.parquet
│   └── Transaction.parquet
└── L1_snapshot/
    └── <交易日>/<证券代码>.parquet
```

`TickData` 是回放使用的 L2 逐笔数据；`L1_snapshot` 是用于结果对比的五档行情快照。

### 初始化 ClickHouse 数据

ClickHouse 表结构脚本位于：

```shell
python scripts/create_local_clickhouse_tables.sql
```

模拟交易 SQLite 表结构脚本位于：

```shell
python scripts/create_trading_sqlite_schema.sql
```

创建完clickhouse表之后，就可以把我们刚刚下载的数据导入进去了

后端启动时会根据配置初始化本地 SQLite 交易库。

## 运行

### 后端

```bash
cargo run
```

默认后端地址：

```text
http://127.0.0.1:5800
```

### 前端开发服务器

```bash
cd webui
npm run dev
```

默认前端地址：

```text
http://127.0.0.1:5173
```

### 前端构建

```bash
cd webui
npm run build
```

### 命令行控制回放

除了 Web UI，也可以使用辅助脚本调用后端回放接口：

```bash
python scripts/replay_controller.py start \
  --start-date 2026-05-14 \
  --end-date 2026-05-14 \
  --start-time 09:30:00.000 \
  --end-time 15:00:00.000 \
  --code 300274.XSHE \
  --speed 10
```

查询状态、暂停、恢复和停止：

```bash
python scripts/replay_controller.py status
python scripts/replay_controller.py pause
python scripts/replay_controller.py resume
python scripts/replay_controller.py stop
```

## Python 程序化交易示例

`scripts/nats_subscribe_snapshots.py` 订阅 NATS 盘口快照，并通过后端 HTTP API
执行一个最小的单标的策略：没有持仓时按卖一买入，有可用持仓时按买一卖出。
脚本会先登录模拟账户；账户不存在时会自动创建。有在途订单时等待，超过 60 秒未成交则
撤单，并在下一次行情到来时重试。

安装 Python 依赖：

```bash
python -m pip install nats-py protobuf
```

启动 NATS、Mirro-Ex 后端和对应标的的行情回放后运行：

```bash
python scripts/nats_subscribe_snapshots.py \
  300274.XSHE
```

建议先加上 `--dry-run --print-snapshots` 验证行情和信号，不实际提交模拟订单。
账户、下单数量和撤单时间等示例配置集中在脚本顶部，可直接修改。

## 快速验证

项目提供脚本用于把官方 L1 盘口 Parquet 和本系统回放导出的订单簿 snapshot Parquet 进行逐行对比。

1. 打开 `config/conf.toml`，确认 `[replay]` 中开启了 snapshot parquet 导出：

```toml
[replay]
write_snapshot_parquet = true
snapshot_parquet_dir = "data/order_book_snapshot"
```

2. 启动后端并执行一次回放，让系统生成 snapshot parquet：

```bash
cargo run
```

回放结束后，默认会在下面的路径生成每个交易日、每个标的一个 snapshot 文件：

```text
data/order_book_snapshot/<交易日>/<证券代码>.parquet
```

例如：

```text
data/order_book_snapshot/2026-05-14/300274.XSHE.parquet
```

3. 使用 Hugging Face 数据集中的同日同标的 L1 Parquet 作为对比基准：

```text
data/AShareTickData/L1_snapshot/<交易日>/<证券代码>.parquet
```

4. 执行对比脚本。参数顺序是：L1 Parquet、回放 snapshot Parquet。

```bash
python scripts/compare_l1_to_snapshots.py \
  data/AShareTickData/L1_snapshot/2026-05-14/300274.XSHE.parquet \
  data/order_book_snapshot/2026-05-14/300274.XSHE.parquet \
  --mismatch-output data/compare/300274.XSHE_mismatch.csv
```

5. 查看终端输出中的关键指标：

```text
exact_match_rows=...
mismatch_rows=...
no_snapshot_in_window=...
match_rate=...
```

如果指定了 `--mismatch-output`，不一致的行会写入 CSV，便于继续排查具体的档位价格和数量差异。

## 常见问题

### 验证的脚本为什么要有一个时间差去对比？

如果你看了compare_l1_to_snapshot.py，会注意到有一个参数：`--window-ms`，用于在这个时间窗口范围内来进行对比。

为什么不按照时间戳直接来对比呢，这是因为数据商（或者说交易所）给的L1数据不是**精准**的时间点，例如 `09:32:00` 的L1数据，并不一定就是完全精准的时间点，有可能是 `09:32:00.666`, `09:32:01.012` ，所以我在对比生成的盘口和L1数据的时候，用了个2s的间隔，也就是生成的盘口如果在2s内能找到相同的L1数据，那么我就认为这个盘口生成的没有问题

## 贡献

欢迎提交 issue 和 pull request。贡献代码前建议先运行：

```bash
cargo fmt
cargo check
cargo test
cd webui && npm run build
```
## 作者

- cooronx

## 许可证

本项目采用 MIT License，详见 [LICENSE](LICENSE)。
