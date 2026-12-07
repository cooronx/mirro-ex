use std::collections::HashMap;

use anyhow::Result;
use clickhouse::{Row, sql::Identifier};
use serde::Deserialize;

use crate::config::{DbConfig, DbSource};
use crate::db::dbpool::build_client;
use crate::matcher::order_book::{is_sz_convertible, legacy_bond_day};

pub async fn query_previous_closes(
    config: &DbConfig,
    day: &str,
    codes: &[String],
) -> Result<HashMap<String, i64>> {
    if !legacy_bond_day(day) || (!codes.is_empty() && !codes.iter().any(|c| is_sz_convertible(c))) {
        return Ok(HashMap::new());
    }
    let table = config
        .tables
        .l1_snapshot
        .as_deref()
        .or_else(|| (config.source == DbSource::Cquote).then_some("L1_report_distributed"));
    let Some(table) = table else {
        return Ok(HashMap::new());
    };
    #[derive(Row, Deserialize)]
    struct Reference {
        symbol: String,
        price: i64,
    }
    let rows = build_client(config).query(
        "SELECT symbol, toInt64(argMin(last_close, date) * 10000) AS price FROM ?
         WHERE EventDate = toDate(?) AND last_close > 0
           AND (startsWith(symbol, 'SZ123') OR startsWith(symbol, 'SZ127') OR startsWith(symbol, 'SZ128'))
         GROUP BY symbol"
    ).bind(Identifier(table)).bind(day).fetch_all::<Reference>().await?;
    Ok(rows
        .into_iter()
        .map(|r| (format!("{}.XSHE", &r.symbol[2..]), r.price))
        .collect())
}
