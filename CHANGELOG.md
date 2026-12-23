# Changelog

Notable changes to this module. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and versions follow [semantic versioning](https://semver.org/).

## [1.8.0]

### Removed

- `perps.CodeCreateOrderBanned`. The exchange no longer bans an account from creating orders for
  reaching the open-orders cap: each create over the cap fails with
  `perps.CodeCreateOrderMaxOpenOrders`.

## [1.7.0]

### Removed

- `perps.CodeCreateOrderSelfTrade`, `perps.CodeModifyOrderSelfTrade`,
  `options.CodeCreateOrderSelfTrade` and `options.CodeModifyOrderSelfTrade`. The exchange never
  rejects an order that would trade against one of your own: it cancels your resting order and
  keeps the new one.

## [1.6.0]

### Changed

- `CreatedAt` and `UpdatedAt` on `perps.Trade` are renamed `OrderCreatedAt` and `OrderFilledAt`,
  matching the fields the exchange now sends. They were always 0 before.

## [1.5.0]

### Added

- `options.Client.OrderStatusByClientRequestID`, which looks an order up by the
  `ClientRequestID` of a request sent for it, for when its `OrderID` is unknown.
- `ClientRequestID` on `options.OpenOrder` and `options.RecentOrder`.
- `CreateRequestID` on `options.Order`, `options.OpenOrder` and `options.RecentOrder`.
- `perps.CodeCreateOrderMinNotional` and `perps.CodeModifyOrderMinNotional`, returned when an
  order's value (price × quantity) is below the market's minimum order value.

### Removed

- `options.CreateOrderRequest.OrderID`: the exchange assigns every order's `OrderID`. An options
  create whose outcome is unknown is looked up by its `ClientRequestID`.
- `rails.Error.OrderID`, which carried that `OrderID`.
- `options.CodeCreateOrderDuplicateOrderID`.

## [1.4.0]

### Added

- `perps.MarketDataDropped` and `options.MarketDataDropped`, delivered once a consumer that fell
  behind on `Events()` has caught up, with the number of market data events dropped meanwhile.

### Changed

- `Events()` no longer applies backpressure. The connection never waits for the consumer: what
  does not fit in the buffer is queued, and past 16 times the buffer (16,384 events at the
  default `WithEventBuffer` of 1024) public market data is dropped until the consumer catches
  up. Fills, rejections, account streams and connection events are never dropped. `Close`
  hands over what still fits in the buffer and drops the rest.
- `Hooks.HTTPDone` is documented as covering API calls only; the token mint is not reported.

### Fixed

- A consumer that falls behind on `Events()` no longer stalls the connection: the server's pings
  are still answered and every command still gets its answer.
- `rails.Credentials` no longer prints its API key or secret through `fmt` or `log/slog`. A
  type that embeds it now prints as the redacted credentials alone.
- The HTTP client follows a redirect only within the origin it started at; one to another
  origin would have carried the API key and secret with it. This covers a client passed to
  `WithHTTPClient` too, unless it sets its own `CheckRedirect`.
- A token refresh refused for longer than the cached token had left is no longer retried as
  soon as that token expires; the refusal is honoured until its `Retry-After`.
- A bare rate-limit frame is no longer reported as dropping a command (`ErrNotSent`) when an
  earlier command whose caller stopped waiting is still unanswered: either may be the one dropped.
- A perps `Subscribe` or `Unsubscribe` during a server-initiated handover waits for the
  replacement connection instead of going out on the draining one, so the replacement keeps the
  change.
- A call already waiting on the pacer when a longer cooldown starts now waits that cooldown out
  instead of going out at its original turn.
- The pacer cools a class down on any `429` that names a `Retry-After`, not only on one carrying
  `rails.CodeTooManyRequests`.
- An HTTP call that waited on the pacer or a retry delay fetches its token after the wait, so a
  long wait no longer sends a token that expired meanwhile.

## [1.3.0]

### Added

- `rails.CodeMarketDisabled`, returned when a WebSocket connection, subscription or command
  names a Perpetuals market that is disabled or does not exist.

## [1.2.0]

### Added

- `perps.CodeCreateOrderMarketHalted`, `perps.CodeCancelOrderMarketHalted`,
  `perps.CodeModifyOrderMarketHalted` and `perps.CodeUpdateMarginMarketHalted`, returned when
  a market's trading state refuses a create, cancel, modify or margin update.

## [1.1.0]

### Added

- `options.Contract.LotSize`, the quantity step of a contract. An order quantity must be a
  positive multiple of it; `"1"` means whole contracts only.
- `options.ContractState.LotSize` and `options.ContractUpdate.LotSize` on the contracts
  stream. Updates carry it, so a lot size change reaches you without a new snapshot.

## [1.0.0]

The first release.

- `perps.NewClient`, the client for the perpetuals API: orders created, modified and cancelled
  over the WebSocket, isolated margin, and typed events for fills, rejections, trades and the
  order book; HTTP reads for orders, fills, balances, positions, the ledger and public market
  data, plus leverage, margin mode and cancel-all.
- `options.NewClient`, the client for the options API: contracts, account and order reads over
  HTTP with paging and cancel-all; order commands over the WebSocket for the contracts of an
  `options.Scope`, with cancels and reduce-only creates falling back to HTTP while the socket
  is down; streams and snapshots for contracts, quotes, the order book, trades, positions,
  orders, settlements and the account summary.
- Bearer tokens minted from the API key and refreshed before they expire.
- Reconnects with backoff, session resume, subscriptions restored after a reconnect, and
  application-level keepalive.
- Retries for idempotent HTTP reads, honouring `Retry-After`; nothing that changes state is
  sent again unasked.
- Opt-in client-side pacing per class of operation, from the documented budgets
  (`perps.NewPacer`, `options.NewPacer`, `rails.WithPacer`).
- `*rails.Error` for every failure the exchange describes, with `errors.Is` sentinels and one
  `Code` constant per documented condition (`rails.Code*`, `perps.Code*`, `options.Code*`).
- `rails.Hooks` for connect phases, pings, command acknowledgement and answer times, HTTP
  calls and pacing.
- Latency telemetry reported to Rails once a minute, on by default; `rails.WithTelemetry(false)`
  or `RAILS_SDK_TELEMETRY=off` turns it off.
- `rails.Production()` (the default) and `rails.Sandbox()` environments, or a custom one.
- Runnable programs under `examples/` for both products.
