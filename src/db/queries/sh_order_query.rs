use clickhouse::{Row, sql::Identifier};
use serde::Deserialize;
use thiserror::Error;

use crate::common::{L2Order, Market, OrderDirection, OrderType};
use crate::config::DbSource;
use crate::db::dbpool::{DbPool, DbPoolError};

pub use super::order_query_common::ChannelMessageRange;
use super::order_query_common::{
    RawOrderMessageRange, build_message_range, display_code, source_code, validate_message_range,
    validate_time_range,
};

pub type Result<T> = std::result::Result<T, SHOrderQueryError>;

#[derive(Debug, Error)]
pub enum SHOrderQueryError {
    #[error("failed to acquire db client from pool")]
    AcquireClient(#[from] DbPoolError),
    #[error(
        "invalid shanghai order time range: start_time_ms={start_time_ms}, end_time_ms={end_time_ms}"
    )]
    InvalidTimeRange {
        start_time_ms: i64,
        end_time_ms: i64,
    },
    #[error(
        "invalid shanghai order message range: begin_message_number={begin_message_number}, end_message_number={end_message_number}"
    )]
    InvalidMessageRange {
        begin_message_number: i64,
        end_message_number: i64,
    },
    #[error("shanghai order message range overflow: channel={channel}, max_seq={max_seq}")]
    MessageRangeOverflow { channel: i64, max_seq: i64 },
    #[error("failed to execute clickhouse order query")]
    Query(#[source] clickhouse::error::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SHOrderRangeQuery {
    pub day: String,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub codes: Vec<String>,
    pub table_name: String,
}

impl SHOrderRangeQuery {
    pub fn new(
        day: impl Into<String>,
        start_time_ms: i64,
        end_time_ms: i64,
        table_name: impl Into<String>,
    ) -> Self {
        Self {
            day: day.into(),
            start_time_ms,
            end_time_ms,
            codes: Vec::new(),
            table_name: table_name.into(),
        }
    }

    pub fn with_codes<I, S>(mut self, codes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.codes = codes.into_iter().map(Into::into).collect();
        self
    }

    fn validate(&self) -> Result<()> {
        validate_time_range(
            self.start_time_ms,
            self.end_time_ms,
            |start_time_ms, end_time_ms| SHOrderQueryError::InvalidTimeRange {
                start_time_ms,
                end_time_ms,
            },
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SHOrderByRangeQuery {
    pub day: String,
    pub channel: i64,
    pub begin_message_number: i64,
    pub end_message_number: i64,
    pub codes: Vec<String>,
    pub table_name: String,
}

impl SHOrderByRangeQuery {
    pub fn new(
        day: impl Into<String>,
        channel: i64,
        begin_message_number: i64,
        end_message_number: i64,
        table_name: impl Into<String>,
    ) -> Self {
        Self {
            day: day.into(),
            channel,
            begin_message_number,
            end_message_number,
            codes: Vec::new(),
            table_name: table_name.into(),
        }
    }

    pub fn with_codes<I, S>(mut self, codes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.codes = codes.into_iter().map(Into::into).collect();
        self
    }

    fn validate(&self) -> Result<()> {
        validate_message_range(
            self.begin_message_number,
            self.end_message_number,
            |begin_message_number, end_message_number| SHOrderQueryError::InvalidMessageRange {
                begin_message_number,
                end_message_number,
            },
        )
    }
}

/// 查询指定时间窗口内，沪市逐笔委托数据在各个 channel 上的消息号范围。
///
/// # 参数
/// - `pool`: ClickHouse 连接池，用于执行范围查询。
/// - `query`: 查询条件，包含交易日、时间窗口以及表名。
///
/// # 返回值
/// - `Ok(Vec<ChannelMessageRange>)`: 每个活跃 channel 一条消息号范围记录，结果按 `channel` 升序返回。
/// - `Err(SHOrderQueryError)`: 查询参数非法、连接池取连接失败或 ClickHouse 查询失败时返回错误。
///
/// # 注意事项
/// - 时间窗口语义为 `[start_time_ms, end_time_ms)`，也就是左闭右开。
/// - 返回的 `ChannelMessageRange` 也采用半开区间 `[begin_message_number, end_message_number)`。
/// - `end_message_number` 是排他上界，等于该 channel 在窗口内最后一条消息号加一，后续按批次读取时不会重复读取尾部消息。
pub async fn query_sh_order_message_ranges(
    pool: &DbPool,
    query: &SHOrderRangeQuery,
) -> Result<Vec<ChannelMessageRange>> {
    query.validate()?;

    let client = pool.get_one().await?;

    let mut sql = String::from(
        r#"
        SELECT
            MIN(message_number) AS min_seq,
            MAX(message_number) AS max_seq,
            channel
        FROM ?
        WHERE EventDate = toDate(?)
          AND time >= fromUnixTimestamp64Milli(?)
          AND time < fromUnixTimestamp64Milli(?)
    "#,
    );

    if !query.codes.is_empty() {
        sql.push_str(" AND code IN (");
        for index in 0..query.codes.len() {
            if index > 0 {
                sql.push_str(", ");
            }
            sql.push('?');
        }
        sql.push(')');
    }

    sql.push_str(" GROUP BY channel ORDER BY channel");

    let mut db_query = client
        .query(&sql)
        .bind(Identifier(&query.table_name))
        .bind(&query.day)
        .bind(query.start_time_ms)
        .bind(query.end_time_ms);

    for code in &query.codes {
        db_query = db_query.bind(source_code(pool.source(), code));
    }

    let rows = db_query
        .fetch_all::<RawOrderMessageRange>()
        .await
        .map_err(SHOrderQueryError::Query)?;

    rows.into_iter()
        .map(|row| {
            build_message_range(row, |channel, max_seq| {
                SHOrderQueryError::MessageRangeOverflow { channel, max_seq }
            })
        })
        .collect()
}

/// 查询指定 message range 内，沪市某个 channel 的逐笔委托明细。
///
/// # 参数
/// - `pool`: ClickHouse 连接池，用于执行明细查询。
/// - `query`: 查询条件，包含交易日、channel、消息号范围以及表名。
///
/// # 返回
/// - `Ok(Vec<L2Order>)`: 该 channel 在指定消息号范围内的逐笔委托明细，结果按 `message_number` 升序返回。
/// - `Err(SHOrderQueryError)`: 查询参数非法、连接池取连接失败或 ClickHouse 查询失败时返回错误。
///
/// # 注意事项
/// - 消息号范围语义为 `[begin_message_number, end_message_number)`，也就是左闭右开。
/// - 结果按 `message_number` 排序，适合直接用于后续按 channel 的顺序回放。
/// - 返回的 `L2Order.message_number` 对应原始 `message_number` 字段。
pub async fn query_sh_orders_by_range(
    pool: &DbPool,
    query: &SHOrderByRangeQuery,
) -> Result<Vec<L2Order>> {
    query.validate()?;

    let client = pool.get_one().await?;
    let direction = if pool.source() == DbSource::Cquote {
        "bs_flag"
    } else {
        "direction"
    };
    let mut sql = format!(
        r#"
        SELECT
            channel,
            message_number,
            code,
            toUnixTimestamp64Milli(time) AS timestamp_ms,
            toInt64(price * 10000) AS price,
            toInt64(volume) AS volume,
            {direction} AS direction,
            order_type,
            order_number
        FROM ?
        WHERE EventDate = toDate(?)
          AND message_number >= ?
          AND message_number < ?
          AND channel = ?
    "#,
    );

    if !query.codes.is_empty() {
        sql.push_str(" AND code IN (");
        for index in 0..query.codes.len() {
            if index > 0 {
                sql.push_str(", ");
            }
            sql.push('?');
        }
        sql.push(')');
    }

    sql.push_str(" ORDER BY message_number");

    let mut db_query = client
        .query(&sql)
        .bind(Identifier(&query.table_name))
        .bind(&query.day)
        .bind(query.begin_message_number)
        .bind(query.end_message_number)
        .bind(query.channel);

    for code in &query.codes {
        db_query = db_query.bind(source_code(pool.source(), code));
    }

    let rows = db_query
        .fetch_all::<RawSHOrder>()
        .await
        .map_err(SHOrderQueryError::Query)?;

    Ok(rows
        .into_iter()
        .map(|mut row| {
            row.code = display_code(pool.source(), row.code);
            L2Order::from(row)
        })
        .collect())
}

#[derive(Debug, Row, Deserialize)]
struct RawSHOrder {
    channel: i64,
    message_number: i64,
    code: String,
    timestamp_ms: i64,
    price: i64,
    volume: i64,
    direction: i8,
    order_type: i8,
    order_number: i64,
}

impl From<RawSHOrder> for L2Order {
    fn from(value: RawSHOrder) -> Self {
        Self {
            market: Market::XSHG,
            channel: value.channel,
            message_number: value.message_number,
            code: value.code,
            price: value.price,
            volume: value.volume,
            direction: normalize_sh_order_direction(value.direction),
            order_type: normalize_sh_order_type(value.order_type),
            timestamp_ms: value.timestamp_ms,
            order_number: value.order_number,
        }
    }
}

fn normalize_sh_order_direction(bs_flag: i8) -> OrderDirection {
    match bs_flag {
        2 => OrderDirection::Buy,
        3 => OrderDirection::Sell,
        _ => OrderDirection::Unknown,
    }
}

fn normalize_sh_order_type(order_type: i8) -> OrderType {
    match order_type {
        0 => OrderType::Limit,
        1 => OrderType::Cancel,
        _ => OrderType::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::RawSHOrder;
    use crate::common::{Market, OrderDirection, OrderType};

    #[test]
    fn normalizes_sh_order_values() {
        let order = crate::common::L2Order::from(RawSHOrder {
            channel: 3,
            message_number: 668_434,
            code: "600000".to_string(),
            timestamp_ms: 1_700_000_000_123,
            price: 123_450,
            volume: 900,
            direction: 2,
            order_type: 1,
            order_number: 88,
        });

        assert_eq!(order.market, Market::XSHG);
        assert_eq!(order.message_number, 668_434);
        assert_eq!(order.direction, OrderDirection::Buy);
        assert_eq!(order.order_type, OrderType::Cancel);
        assert_eq!(order.order_number, 88);
    }
}
