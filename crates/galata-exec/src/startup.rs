//! Strict post-cleanup evidence for existing, unmanaged checkpoints.
use crate::{
    checkpoint::Checkpoint,
    derive::DeriveVenue,
    exec::Assets,
    sign::Address,
    window::{self, FillIn},
};
use async_nats::jetstream;
use galata_exec_core::recovery::{Fact, Inventory, Observation};
use galata_wire::{Account, Num, Ticker, Venue};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};

pub(crate) struct Evidence {
    fills: Vec<FillIn>,
    positions: BTreeMap<String, Num>,
}

// Only accounts with a pre-existing checkpoint have an inventory to compare.
// Never bootstrap from the very same observations used to verify the account.
pub(crate) async fn verify(
    js: &jetstream::Context,
    venue: &str,
    alias: &str,
    read: impl Future<Output = Result<Evidence, &'static str>>,
) -> Result<Option<crate::live_checkpoint::Session>, &'static str> {
    let check = async {
        let venue = Venue::new(venue).map_err(|_| "invalid venue")?;
        let alias = Account::new(alias).map_err(|_| "invalid alias")?;
        let bucket = js
            .get_key_value(galata_broker::streams::PLACEMENTS_BUCKET)
            .await
            .map_err(|_| "checkpoint store unavailable")?;
        let key = Checkpoint::new(&bucket, venue.clone(), alias.clone());
        let Some(previous) = key
            .read::<Option<crate::checkpoint::withdrawals::Withdrawals>>()
            .await
            .map_err(|_| "unreadable or managed checkpoint")?
        else {
            return Ok(None);
        };
        let mut evidence = read.await?;
        evidence.fills.sort_by_key(|f| f.time_ms);
        let facts = evidence
            .fills
            .into_iter()
            .map(|f| {
                let client = f
                    .cloid
                    .filter(|c| !c.is_empty())
                    .ok_or("unattributed fill")?;
                if f.time_ms == 0 || f.size <= Num::ZERO {
                    return Err("invalid execution");
                }
                Ok(Observation {
                    venue: venue.clone(),
                    alias: alias.clone(),
                    ticker: Ticker::new(&f.coin).map_err(|_| "invalid instrument")?,
                    client,
                    order: f.order_id,
                    at: i64::try_from(f.time_ms).map_err(|_| "invalid time")?,
                    fact: Fact::Trade(f.trade_id, f.side, f.size),
                })
            })
            .collect::<Result<Vec<_>, &'static str>>()?;
        let inventory = Inventory {
            venue,
            alias,
            positions: evidence.positions,
            open: Default::default(),
            managed: previous.1.managed.as_ref().map(|_| Default::default()),
        };
        let (revision, state) = key
            .recover(previous, &inventory, facts)
            .await
            .map_err(|_| "checkpoint mismatch or stale revision")?;
        Ok(Some(crate::live_checkpoint::Session {
            bucket,
            revision,
            state,
        }))
    };
    tokio::time::timeout(Duration::from_secs(5), check)
        .await
        .unwrap_or(Err("checkpoint verification timed out"))
}

pub(crate) async fn hyperliquid<V: crate::venue::Venue>(
    venue: &V,
    sub: Address,
    assets: &Assets,
    shared: bool,
) -> Result<Evidence, &'static str> {
    if shared {
        return Err("shared protection requires independent reconciliation");
    }
    let answer = venue.info(json!({"type":"userFillsByTime","user":sub.text(),"startTime":0,"aggregateByTime":false})).await.map_err(|_| "history unavailable")?;
    let rows = answer.as_array().ok_or("missing history")?;
    // A full time page can split trades at the same timestamp.
    if rows.len() >= 2000 {
        return Err("possibly truncated history");
    }
    let fills = rows
        .iter()
        .map(|r| window::venue_fill(r).ok_or("invalid fill"))
        .collect::<Result<Vec<_>, _>>()?;
    for dex in assets.dexes() {
        let mut ask = json!({"type":crate::exec::OPEN_ORDERS,"user":sub.text()});
        if !dex.is_empty() {
            ask["dex"] = json!(dex);
        }
        let open = venue.info(ask).await.map_err(|_| "orders unavailable")?;
        if !open.as_array().is_some_and(Vec::is_empty) {
            return Err("open or unreadable orders");
        }
    }
    let (positions, _) = window::baseline(venue, sub, assets, crate::venue::now_ms())
        .await
        .map_err(|_| "positions unavailable")?;
    Ok(Evidence { fills, positions })
}

pub(crate) async fn derive<V: DeriveVenue>(venue: &V, sub: u64) -> Result<Evidence, &'static str> {
    let params = json!({"subaccount_id":sub});
    let history = venue.private("private/get_trade_history", json!({"subaccount_id":sub,"from_timestamp":0,"to_timestamp":crate::venue::now_ms(),"page":1,"page_size":1000})).await.map_err(|_| "history unavailable")?;
    let rows = history["trades"].as_array().ok_or("missing history")?;
    if history["pagination"]["num_pages"].as_u64() != Some(1) || rows.len() >= 1000 {
        return Err("possibly truncated history");
    }
    let fills = rows
        .iter()
        .map(|r| {
            if r["subaccount_id"].as_u64() != Some(sub) {
                return Err("foreign trade");
            }
            crate::derive_serve::trade_fill(r).ok_or("invalid trade")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let open = venue
        .private("private/get_open_orders", params.clone())
        .await
        .map_err(|_| "orders unavailable")?;
    if open["subaccount_id"].as_u64() != Some(sub)
        || !open["orders"].as_array().is_some_and(Vec::is_empty)
    {
        return Err("open or unreadable orders");
    }
    let state = venue
        .private("private/get_positions", params)
        .await
        .map_err(|_| "positions unavailable")?;
    if state["subaccount_id"].as_u64() != Some(sub) {
        return Err("foreign positions");
    }
    let mut positions = BTreeMap::new();
    for row in state["positions"].as_array().ok_or("missing positions")? {
        let ticker = row["instrument_name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("invalid position")?;
        let size: Num =
            serde_json::from_value(row["amount"].clone()).map_err(|_| "invalid position size")?;
        if positions.insert(ticker.to_owned(), size).is_some() {
            return Err("duplicate position");
        }
    }
    positions.retain(|_, q| !q.is_zero());
    Ok(Evidence { fills, positions })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_standin::DeriveStandin;

    #[tokio::test]
    async fn derive_rejects_malformed_history_and_surviving_orders() {
        let venue = DeriveStandin::default();
        let sub = 100;
        let empty = derive(&venue, sub).await.unwrap();
        assert!(empty.fills.is_empty() && empty.positions.is_empty());
        venue.with(|s| {
            s.positions.insert(
                sub,
                vec![json!({"instrument_name":"ETH-PERP","amount":"-2"})],
            );
            s.trades.push(
                json!({"subaccount_id":sub,"instrument_name":"ETH-PERP","direction":"sell",
                "trade_amount":"2","trade_price":"2000","order_id":"o1","trade_id":"t1",
                "label":"client","timestamp":1234}),
            );
        });
        let read = derive(&venue, sub).await.unwrap();
        assert_eq!(read.positions["ETH-PERP"], Num::from(-2));
        assert_eq!(read.fills[0].side, galata_wire::Side::Ask);
        venue.with(|s| s.trades.push(json!({"subaccount_id":sub})));
        assert!(matches!(derive(&venue, sub).await, Err("invalid trade")));
        venue.with(|s| {
            s.trades.clear();
            s.rest(sub, "ETH-PERP", "client");
        });
        assert!(matches!(
            derive(&venue, sub).await,
            Err("open or unreadable orders")
        ));
    }
}
