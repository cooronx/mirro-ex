use clickhouse::Row;
use serde::Deserialize;

use crate::config::DbSource;

pub(crate) fn source_code(source: DbSource, code: &str) -> String {
    if source == DbSource::Cquote {
        if let Some(digits) = code.strip_suffix(".XSHG") {
            return format!("SH{digits}");
        }
        if let Some(digits) = code.strip_suffix(".XSHE") {
            return format!("SZ{digits}");
        }
    }
    code.to_string()
}

pub(crate) fn display_code(source: DbSource, code: String) -> String {
    if source == DbSource::Cquote {
        if let Some(digits) = code.strip_prefix("SH") {
            return format!("{digits}.XSHG");
        }
        if let Some(digits) = code.strip_prefix("SZ") {
            return format!("{digits}.XSHE");
        }
    }
    code
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelMessageRange {
    pub channel: i64,
    pub begin_message_number: i64,
    pub end_message_number: i64,
}

#[derive(Debug, Row, Deserialize)]
pub(crate) struct RawOrderMessageRange {
    pub(crate) min_seq: i64,
    pub(crate) max_seq: i64,
    pub(crate) channel: i64,
}

pub(crate) fn validate_time_range<E>(
    start_time_ms: i64,
    end_time_ms: i64,
    make_err: impl FnOnce(i64, i64) -> E,
) -> std::result::Result<(), E> {
    if end_time_ms <= start_time_ms {
        return Err(make_err(start_time_ms, end_time_ms));
    }

    Ok(())
}

pub(crate) fn validate_message_range<E>(
    begin_message_number: i64,
    end_message_number: i64,
    make_err: impl FnOnce(i64, i64) -> E,
) -> std::result::Result<(), E> {
    if end_message_number <= begin_message_number {
        return Err(make_err(begin_message_number, end_message_number));
    }

    Ok(())
}

pub(crate) fn build_message_range<E>(
    value: RawOrderMessageRange,
    make_overflow_err: impl FnOnce(i64, i64) -> E,
) -> std::result::Result<ChannelMessageRange, E> {
    let end_message_number = value
        .max_seq
        .checked_add(1)
        .ok_or_else(|| make_overflow_err(value.channel, value.max_seq))?;

    Ok(ChannelMessageRange {
        channel: value.channel,
        begin_message_number: value.min_seq,
        end_message_number,
    })
}

#[cfg(test)]
mod tests {
    use super::{display_code, source_code};
    use crate::config::DbSource;

    #[test]
    fn maps_both_markets_and_leaves_local_codes_unchanged() {
        for (canonical, raw) in [("600410.XSHG", "SH600410"), ("000651.XSHE", "SZ000651")] {
            assert_eq!(source_code(DbSource::Cquote, canonical), raw);
            assert_eq!(source_code(DbSource::Cquote, raw), raw);
            assert_eq!(display_code(DbSource::Cquote, raw.into()), canonical);
            assert_eq!(display_code(DbSource::Cquote, canonical.into()), canonical);
            for code in [canonical, raw] {
                assert_eq!(source_code(DbSource::Local, code), code);
                assert_eq!(display_code(DbSource::Local, code.into()), code);
            }
        }
    }

    // 使用本地 cquote 配置，只读取一个时间窗口内各频道的首个消息批次。
    #[tokio::test]
    #[ignore = "requires cquote access and config/conf.toml; run with --ignored"]
    async fn reads_cquote_orders_and_transactions() {
        use super::super::{sh_order_query::*, sz_order_query::*, transaction_query::*};
        use crate::common::Market;
        use crate::config::AppConfig;
        use crate::db::dbpool::DbPool;

        let check = async {
            let config = AppConfig::load().unwrap();
            assert_eq!(config.db.source, DbSource::Cquote);
            let pool = DbPool::new(&config.db).unwrap();
            assert_eq!(pool.clone().source(), DbSource::Cquote);
            eprintln!("cquote: connection check");
            let client = pool.get_one().await.unwrap();
            assert_eq!(
                client
                    .query("SELECT toUInt8(1)")
                    .fetch_one::<u8>()
                    .await
                    .unwrap(),
                1
            );
            drop(client);
            let day = std::env::var("CQUOTE_TEST_DAY").unwrap_or_else(|_| "2026-05-12".into());
            let start = chrono::DateTime::parse_from_rfc3339(&format!("{day}T09:30:00+08:00"))
                .unwrap()
                .timestamp_millis();
            let end = start + 60_000;
            let codes = ["600410.XSHG", "000651.XSHE"];

            let query = SHOrderRangeQuery::new(&day, start, end, &config.db.tables.sh_order)
                .with_codes(codes);
            eprintln!("cquote: query_sh_order_message_ranges");
            let ranges = query_sh_order_message_ranges(&pool, &query).await.unwrap();
            assert!(!ranges.is_empty());
            for range in ranges {
                let query = SHOrderByRangeQuery::new(
                    &day,
                    range.channel,
                    range.begin_message_number,
                    range
                        .end_message_number
                        .min(range.begin_message_number + 32),
                    &config.db.tables.sh_order,
                )
                .with_codes(codes);
                eprintln!("cquote: query_sh_orders_by_range channel={}", range.channel);
                let rows = query_sh_orders_by_range(&pool, &query).await.unwrap();
                assert!(!rows.is_empty());
                assert!(
                    rows.iter()
                        .all(|row| row.code == codes[0] && row.market == Market::XSHG)
                );
            }

            let query = SZOrderRangeQuery::new(&day, start, end, &config.db.tables.sz_order)
                .with_codes(codes);
            eprintln!("cquote: query_sz_order_message_ranges");
            let ranges = query_sz_order_message_ranges(&pool, &query).await.unwrap();
            assert!(!ranges.is_empty());
            for range in ranges {
                let query = SZOrderByRangeQuery::new(
                    &day,
                    range.channel,
                    range.begin_message_number,
                    range
                        .end_message_number
                        .min(range.begin_message_number + 32),
                    &config.db.tables.sz_order,
                )
                .with_codes(codes);
                eprintln!("cquote: query_sz_orders_by_range channel={}", range.channel);
                let rows = query_sz_orders_by_range(&pool, &query).await.unwrap();
                assert!(!rows.is_empty());
                assert!(
                    rows.iter()
                        .all(|row| row.code == codes[1] && row.market == Market::XSHE)
                );
            }

            let query = TransactionRangeQuery::new(&day, start, end, &config.db.tables.transaction)
                .with_codes(codes);
            eprintln!("cquote: query_transaction_message_ranges");
            let ranges = query_transaction_message_ranges(&pool, &query)
                .await
                .unwrap();
            assert!(!ranges.is_empty());
            let mut markets = Vec::new();
            for range in ranges {
                let query = TransactionByRangeQuery::new(
                    &day,
                    range.channel,
                    range.begin_message_number,
                    range
                        .end_message_number
                        .min(range.begin_message_number + 32),
                    &config.db.tables.transaction,
                )
                .with_codes(codes);
                eprintln!(
                    "cquote: query_transactions_by_range channel={}",
                    range.channel
                );
                let rows = query_transactions_by_range(&pool, &query).await.unwrap();
                assert!(!rows.is_empty());
                for row in rows {
                    assert!(codes.contains(&row.code.as_str()));
                    assert_ne!(row.market, Market::Unknown);
                    markets.push(row.market);
                }
            }
            assert!(markets.contains(&Market::XSHG));
            assert!(markets.contains(&Market::XSHE));
        };
        tokio::time::timeout(std::time::Duration::from_secs(60), check)
            .await
            .expect("cquote read check exceeded 60 seconds");
    }
}
