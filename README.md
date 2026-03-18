# Binance local websocket fan-out proxy

This proxy lets many local websocket clients share the same upstream Binance market-data subscription.

## What it supports

Supported stream families:

- `<symbol>@aggTrade`
- `<symbol>@trade`
- `<symbol>@depth`
- `<symbol>@depth@100ms`
- `<symbol>@depth5`
- `<symbol>@depth10`
- `<symbol>@depth20`
- `<symbol>@depth5@100ms`
- `<symbol>@depth10@100ms`
- `<symbol>@depth20@100ms`

The proxy opens **one upstream Binance websocket per unique stream** and then fans that data out to any number of local clients.

Examples:

- 10 local apps subscribe to `btcusdt@trade` -> the proxy keeps **1** Binance websocket for that stream.
- 10 local apps subscribe to `btcusdt@trade` and `btcusdt@depth@100ms` -> the proxy keeps **2** Binance websockets total.

## Build

```bash
go build -o binance-ws-proxy .
```

## Run

```bash
./binance-ws-proxy \
  -listen 127.0.0.1:8080 \
  -binance-base wss://stream.binance.com:9443
```

You can also point `-binance-base` at the market-data-only domain:

```bash
./binance-ws-proxy -binance-base wss://data-stream.binance.vision
```

## Local endpoints

### Raw-style endpoint

Single-stream connect:

```text
ws://127.0.0.1:8080/ws/btcusdt@trade
```

Empty connect, then subscribe later:

```text
ws://127.0.0.1:8080/ws
```

### Combined-style endpoint

```text
ws://127.0.0.1:8080/stream?streams=btcusdt@aggTrade/btcusdt@depth@100ms
```

## Control messages

The proxy accepts Binance-style control messages from local clients:

Subscribe:

```json
{"method":"SUBSCRIBE","params":["btcusdt@trade","btcusdt@depth@100ms"],"id":1}
```

Unsubscribe:

```json
{"method":"UNSUBSCRIBE","params":["btcusdt@depth@100ms"],"id":2}
```

List subscriptions:

```json
{"method":"LIST_SUBSCRIPTIONS","id":3}
```

Set combined mode:

```json
{"method":"SET_PROPERTY","params":["combined",true],"id":4}
```

Get combined mode:

```json
{"method":"GET_PROPERTY","params":["combined"],"id":5}
```

## HTTP endpoints

- `GET /healthz`
- `GET /stats`

## Notes

- The proxy disconnects slow local consumers whose outbound queue fills up.
- Upstream Binance connections automatically reconnect.
- Binance will disconnect websocket connections after about 24 hours, so reconnect handling is expected.
- This implementation uses only the Go standard library.
