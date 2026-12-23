//! **A venue's spot pairs** (`summary-algo-windows-usd-trades`,
//! `market-metadata`): each pair's venue name, base and quote tokens, whether
//! active and its mark, as the venue's capture last read them.
//!
//! ```text
//!   GET /v1/spot-pairs/{venue}    the latest spot listing, or 404
//! ```
//!
//! **Answered from the bus alone**: the spot listing capture publishes on
//! `listings.<venue>.spot-pairs`, never by asking the venue. The answer
//! carries when the venue was read, so a client judges its marks' age.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::Shared;

/// `GET /v1/spot-pairs/{venue}`: the venue's latest spot listing, or 404
/// naming the venue where none has been published.
pub async fn spot_pairs_route(
    State(markets): State<Shared>,
    Path(venue): Path<String>,
) -> Response {
    match markets.listings.spot_of(&venue) {
        Some(spot) => Json(spot).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            format!("{venue} has published no spot pairs\n"),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use galata_wire::watchlist::{Contract, Listed, Listing, SpotListing, SpotPair};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use crate::{Markets, access, app, routes};

    fn spot(read_at_micros: i64, mark: &str) -> SpotListing {
        SpotListing {
            venue: "hyperliquid".into(),
            read_at_micros,
            refresh_secs: 300,
            pairs: vec![SpotPair {
                name: "@107".into(),
                base: "HYPE".into(),
                quote: "USDC".into(),
                active: true,
                mark: Some(mark.into()),
            }],
        }
    }

    fn perpetuals() -> Listing {
        Listing {
            venue: "hyperliquid".into(),
            part: "main".into(),
            dex: None,
            read_at_micros: 5,
            refresh_secs: 300,
            quote: None,
            instruments: vec![Listed {
                name: "BTC".into(),
                ticker: "BTC".into(),
                contract: Contract::Perpetual,
                active: true,
            }],
        }
    }

    async fn ask(markets: Markets, path: &str) -> (StatusCode, String) {
        let app = app(access::tests::stand_in(), routes(Arc::new(markets)));
        let request =
            Request::get(path).header("Authorization", "Bearer stand-in-token-for-operator");
        let response = app
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn markets() -> (Markets, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        (Markets::over(root.path().to_path_buf()), root)
    }

    #[test]
    fn spot_pairs_and_listings_are_followed_apart_and_the_newest_is_kept() {
        let (markets, _root) = markets();
        let l = &markets.listings;
        l.take_message(&serde_json::to_vec(&perpetuals()).unwrap());
        l.take_message(&serde_json::to_vec(&spot(20, "69.5")).unwrap());
        l.take_message(&serde_json::to_vec(&spot(10, "60")).unwrap());
        l.take_message(b"not a listing");
        assert_eq!(
            l.spot_of("hyperliquid"),
            Some(spot(20, "69.5")),
            "an older read never replaces a newer"
        );
        let parts = l.of("hyperliquid");
        assert_eq!(
            parts.keys().collect::<Vec<_>>(),
            ["main"],
            "no pair is taken for a perpetual"
        );
        assert_eq!(parts["main"], perpetuals());
    }

    #[tokio::test]
    async fn a_venues_spot_pairs_are_served_with_when_they_were_read() {
        let (markets, _root) = markets();
        markets
            .listings
            .take_spot(spot(1_796_000_000_000_000, "69.512"));
        let (status, body) = ask(markets, "/v1/spot-pairs/hyperliquid").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let answer: SpotListing = serde_json::from_str(&body).unwrap();
        assert_eq!(answer, spot(1_796_000_000_000_000, "69.512"));
    }

    #[tokio::test]
    async fn a_venue_without_spot_pairs_is_not_found_naming_it() {
        let (markets, _root) = markets();
        let (status, body) = ask(markets, "/v1/spot-pairs/hyperliquid").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            body.contains("hyperliquid") && !body.contains('['),
            "never an empty list: {body}"
        );
    }

    #[tokio::test]
    async fn the_route_is_behind_the_token() {
        let (markets, _root) = markets();
        let app = app(access::tests::stand_in(), routes(Arc::new(markets)));
        let response = app
            .oneshot(
                Request::get("/v1/spot-pairs/hyperliquid")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}
