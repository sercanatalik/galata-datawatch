# The position snapshot

A snapshot is a book between two UTC times, for a calculator such as Helixio
that values it and explains its P&L (`add-normalized-trade-model`). It is JSON,
the same for every venue: nothing in it needs a venue's conventions to read.

`galata_book::bookings::snapshot` builds one, `galata_wire::snapshot` holds its
types, and `Snapshot::read` reads it. No service serves one yet.

## What it holds

| Field | Holds |
|---|---|
| `version` | `1`. A reader given any other must refuse it. |
| `from_micros`, `to_micros` | The window. An event at its start is in it; one at its end is in the next. |
| `opening`, `closing` | Each strategy's holdings at the two ends, with their average dollar cost. |
| `bookings` | What happened between, in order, each stated once as its newest correction has it. |
| `terms` | What each instrument is: kind, underlying, currencies, multiplier, strike, right, expiry. |
| `opening_prices`, `closing_prices` | The price of each holding at that end, whose it is and when it was stated. |
| `differences` | Where a venue's own position at the end differs. The positions are not adjusted to it. |
| `missing` | What is not known, by account: a price, terms, a fee, a settlement, an unconverted event, a borrow. |

Quantities, prices and amounts are exact decimals written as text. A strategy
of `null` is what no strategy owns. Accounts appear by alias; a snapshot holds
no address, transaction hash or key.

## Reading it

Each booking's `effects` state what it changed for each strategy's holding, so
no rule about products, fees or shared funding is needed:

```text
closing quantity = opening quantity + sum of effect quantity       exactly
P&L = closing quantity x closing usd - opening quantity x opening usd
      + sum of (cash - fees + funding)
```

- `usd` is the dollar value of one unit held, with the multiplier in it.
- A token is one holding whichever pair traded it. A fee paid in the token
  bought leaves less of it, and its dollar cost is in `fees`; the `cash` beside
  it is for the quantity kept, so the two together are what was paid.
- **Look at `missing` first.** An account named there has no supported total,
  except where only `entry` is named, which leaves out realised P&L alone.
- A volatility surface and the underlyings' own levels are not in it. A
  calculator brings those.
- Of a paper account, a snapshot holds one epoch.

## An example

All of it is made up. An option call held from before the window is partly
sold, a perpetual hedges it and is paid funding, and a token is bought with its
fee taken in the token. The option's multiplier is a tenth, to show where it
enters. Its P&L by the rule above is **32.44** dollars. A test builds this
snapshot and compares it with the text here.

```json
{
  "version": 1,
  "from_micros": 86400000000,
  "to_micros": 172800000000,
  "opening": [
    {
      "venue": "derive-xyz",
      "account": "options",
      "epoch": null,
      "strategy": "alpha",
      "held": {
        "position": {
          "venue": "derive-xyz",
          "dex": null,
          "market": "ETH-CALL"
        }
      },
      "quantity": "20",
      "entry_usd": "15"
    }
  ],
  "closing": [
    {
      "venue": "derive-xyz",
      "account": "options",
      "epoch": null,
      "strategy": "alpha",
      "held": {
        "position": {
          "venue": "derive-xyz",
          "dex": null,
          "market": "ETH-CALL"
        }
      },
      "quantity": "15",
      "entry_usd": "15"
    },
    {
      "venue": "hyperliquid",
      "account": "hedge",
      "epoch": null,
      "strategy": null,
      "held": {
        "token": {
          "venue": "hyperliquid",
          "asset": "HYPE"
        }
      },
      "quantity": "9.99",
      "entry_usd": "40"
    },
    {
      "venue": "hyperliquid",
      "account": "hedge",
      "epoch": null,
      "strategy": "alpha",
      "held": {
        "position": {
          "venue": "hyperliquid",
          "dex": null,
          "market": "ETH-PERP"
        }
      },
      "quantity": "-0.8",
      "entry_usd": "4100"
    }
  ],
  "bookings": [
    {
      "booking": {
        "venue": "derive-xyz",
        "account": "options",
        "epoch": null,
        "at_micros": 90000000000,
        "recv_micros": 90000000000,
        "detail": {
          "fill": {
            "instrument": {
              "venue": "derive-xyz",
              "dex": null,
              "market": "ETH-CALL"
            },
            "quantity": "-5",
            "price": "170",
            "fee": {
              "amount": "1",
              "currency": "USDC"
            },
            "order_id": "a2",
            "trade_id": "2",
            "forced": false,
            "context": {
              "reference": null,
              "package": null
            }
          }
        }
      },
      "effects": [
        {
          "strategy": "alpha",
          "held": {
            "position": {
              "venue": "derive-xyz",
              "dex": null,
              "market": "ETH-CALL"
            }
          },
          "quantity": "-5",
          "cash": "85.0",
          "fees": "1",
          "funding": "0"
        }
      ]
    },
    {
      "booking": {
        "venue": "hyperliquid",
        "account": "hedge",
        "epoch": null,
        "at_micros": 93600000000,
        "recv_micros": 93600000000,
        "detail": {
          "fill": {
            "instrument": {
              "venue": "hyperliquid",
              "dex": null,
              "market": "ETH-PERP"
            },
            "quantity": "-0.8",
            "price": "4100",
            "fee": {
              "amount": "1.5",
              "currency": "USDC"
            },
            "order_id": "a3",
            "trade_id": "3",
            "forced": false,
            "context": {
              "reference": null,
              "package": null
            }
          }
        }
      },
      "effects": [
        {
          "strategy": "alpha",
          "held": {
            "position": {
              "venue": "hyperliquid",
              "dex": null,
              "market": "ETH-PERP"
            }
          },
          "quantity": "-0.8",
          "cash": "3280.0",
          "fees": "1.5",
          "funding": "0"
        }
      ]
    },
    {
      "booking": {
        "venue": "hyperliquid",
        "account": "hedge",
        "epoch": null,
        "at_micros": 97200000000,
        "recv_micros": 97200000000,
        "detail": {
          "funding": {
            "instrument": {
              "venue": "hyperliquid",
              "dex": null,
              "market": "ETH-PERP"
            },
            "amount": {
              "amount": "0.35",
              "currency": "USDC"
            }
          }
        }
      },
      "effects": [
        {
          "strategy": "alpha",
          "held": {
            "position": {
              "venue": "hyperliquid",
              "dex": null,
              "market": "ETH-PERP"
            }
          },
          "quantity": "0",
          "cash": "0",
          "fees": "0",
          "funding": "0.35"
        }
      ]
    },
    {
      "booking": {
        "venue": "hyperliquid",
        "account": "hedge",
        "epoch": null,
        "at_micros": 100800000000,
        "recv_micros": 100800000000,
        "detail": {
          "fill": {
            "instrument": {
              "venue": "hyperliquid",
              "dex": null,
              "market": "HYPE/USDC"
            },
            "quantity": "10",
            "price": "40",
            "fee": {
              "amount": "0.01",
              "currency": "HYPE"
            },
            "order_id": "x1",
            "trade_id": "5",
            "forced": false,
            "context": {
              "reference": null,
              "package": null
            }
          }
        }
      },
      "effects": [
        {
          "strategy": null,
          "held": {
            "token": {
              "venue": "hyperliquid",
              "asset": "HYPE"
            }
          },
          "quantity": "9.99",
          "cash": "-399.60",
          "fees": "0.40",
          "funding": "0"
        }
      ]
    }
  ],
  "terms": [
    {
      "instrument": {
        "venue": "derive-xyz",
        "dex": null,
        "market": "ETH-CALL"
      },
      "contract": {
        "option": {
          "strike": "4000",
          "right": "call",
          "expiry_micros": 360000000000
        }
      },
      "underlying": "ETH",
      "quote": "USD",
      "settlement": "USDC",
      "multiplier": "0.1"
    },
    {
      "instrument": {
        "venue": "hyperliquid",
        "dex": null,
        "market": "ETH-PERP"
      },
      "contract": "perpetual",
      "underlying": "ETH",
      "quote": "USDC",
      "settlement": "USDC",
      "multiplier": "1"
    },
    {
      "instrument": {
        "venue": "hyperliquid",
        "dex": null,
        "market": "HYPE/USDC"
      },
      "contract": "spot",
      "underlying": "HYPE",
      "quote": "USDC",
      "settlement": "USDC",
      "multiplier": "1"
    }
  ],
  "opening_prices": [
    {
      "held": {
        "position": {
          "venue": "derive-xyz",
          "dex": null,
          "market": "ETH-CALL"
        }
      },
      "instrument": {
        "venue": "derive-xyz",
        "dex": null,
        "market": "ETH-CALL"
      },
      "price": "155",
      "usd": "15.5",
      "source": "venue_mark",
      "at_micros": 86400000000
    }
  ],
  "closing_prices": [
    {
      "held": {
        "token": {
          "venue": "hyperliquid",
          "asset": "HYPE"
        }
      },
      "instrument": {
        "venue": "hyperliquid",
        "dex": null,
        "market": "HYPE/USDC"
      },
      "price": "41",
      "usd": "41",
      "source": "venue_mark",
      "at_micros": 172800000000
    },
    {
      "held": {
        "position": {
          "venue": "derive-xyz",
          "dex": null,
          "market": "ETH-CALL"
        }
      },
      "instrument": {
        "venue": "derive-xyz",
        "dex": null,
        "market": "ETH-CALL"
      },
      "price": "140",
      "usd": "14.0",
      "source": "venue_mark",
      "at_micros": 172800000000
    },
    {
      "held": {
        "position": {
          "venue": "hyperliquid",
          "dex": null,
          "market": "ETH-PERP"
        }
      },
      "instrument": {
        "venue": "hyperliquid",
        "dex": null,
        "market": "ETH-PERP"
      },
      "price": "4050",
      "usd": "4050",
      "source": "venue_mark",
      "at_micros": 172800000000
    }
  ],
  "differences": [],
  "missing": []
}
```
