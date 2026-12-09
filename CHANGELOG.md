# Changelog

## 0.2.2 (unreleased)

- Without batching, a client keeps and reuses its connections (up to 8 idle, closed after 15 s idle;
  Net::HTTP). `Client.new(..., keepalive: false)` opens a new connection per point as 0.2.1 did.
  `close` also closes the idle connections.
- A request that fails after it was written is not retried: the point may already be stored. The
  call returns `false` and is counted failed.
- A forked child never uses its parent's connections.
- The kept connections now use `keep_alive_timeout` 15 s (Net::HTTP's own default of 2 s closed them
  earlier than the README said). `dup` and `clone` get their own empty pool and lock, so `close` on a
  copy leaves the original's connections alone.
- Only the first 64 KiB of an answer are looked at; one rule for an error answer in every SDK:
  `status` is `"error"`, or `error` is a non-empty string or `true` (`{"error":0}`, `[]`, `{}` are not).
- The `%20` and strict percent-encoded forms of the key are redacted too.
- A trailing slash on a base URL ending in `/api/ez` no longer changes the endpoint.
- README: the Connections and Endpoint sections; the `timeout` text now says it applies without batching.

## 0.2.1 (unreleased)

- Single points are sent as `POST /ez` with the key in the form body, never in the URL (they were a
  GET with the key in the query string). A base URL ending in `/api/ez` (the default) is swapped for
  `/ez`; any other base URL is used as given.
- An HTTP 200 whose body says `{"status":"error"}` (or has a non-empty `error`) returns `false`.
- `timeout: 0` or less means no request timeout on the single-point path too (it made every send
  return `false`); the error text is redacted before it is cut to 200 characters.
