# Changelog

## 0.4.2

- Test wording cleanup.

## 0.4.1

- Flush jitter: a timed flush now waits the flush interval actually in use (10 s by default) times
  a factor drawn uniformly from 0.8 to 1.2, drawn again for every flush (not once per process; a
  forked child draws its own), so clients started together no longer flush in lockstep. The
  default 10 s interval therefore waits 8 s to 12 s, and fast mode 0.8 s to 1.2 s. New option
  `flush_jitter:` (default 0.2; `0` turns it off and the wait is exactly the interval; clamped to
  0..0.5). The 30 s cap applies to the interval, not to the jittered wait: a 30 s interval may
  wait up to 36 s. Full (1,000-point / 64 KiB) batches, `flush`, `close`, the exit flush and
  retries are not delayed or jittered; backoff is unchanged.
- Retry rule: 429 and 503 with a usable `Retry-After` (seconds or HTTP date) are retried after that
  wait. Without one they are retried with the usual backoff (5 tries); after the last try the
  points go back to the front of the buffer (same order, same `t`, cap not lowered), not counted
  failed, and are sent again after a pause; they are dropped (counted) only if the buffer is
  full. An answer whose
  body (first 64 KiB) says "do not retry", in any case, is final whatever its status, even with
  `Retry-After`. 502, 504, timeouts and lost connections are retried as before; 400/415 to a zstd
  body still fall back to plain once.
- Adaptive batch size: `client.batch_points_cap` starts at 1,000. A 429 with `Retry-After` for a
  batch of more than 100 points lowers it to 100 for the rest of the client's life; the batch's
  points go back to the front of the buffer in their original order with their original `t`, and
  leave again as new batches of at most 100 points (not counted failed or dropped; the buffer
  bound still applies). A 429 for a batch of 100 points or fewer is retried as before.
- New `EzStat.flush_jitter_option`, `EzStat.flush_wait` and the constants
  `EzStat::Client::FLUSH_JITTER` and `MAX_FLUSH_JITTER`.

## 0.4.0 (unreleased)

- Batching is on by default: `EzStat::Client.new(key)` batches unless `batch: false` (or
  `batching: false`).
- A batch goes out at 1,000 points or 64 KiB of JSON, or when its oldest point has waited the
  flush interval (10 s by default, was 2 s), on `flush` and on `close`, and at normal exit.
  Requests carry at most 1,000 points (was 100) and 64 KiB of JSON (was 7 KiB); larger sets are
  split.
- `flush_interval:` (seconds, may be a float) sets the interval per client: above 30 s it is
  clamped to 30 s, and zero, a negative number or a non-number means the 10 s default. `fast:
  true` uses 1 s; an explicit `flush_interval:` wins over `fast:`. The timed wait is that interval
  spread by the flush jitter (see 0.4.1).
- Batches of 10 points or more are zstd-compressed (level 3) when the optional `zstd-ruby` gem is
  installed; single points and small batches go uncompressed. A 415, or a 400 to a compressed
  body, sends the same batch again uncompressed and turns compression off for the client.
  `compress: false` opts out.
- One batch id per request (`"batch": "<sender>:<seq>"` in the body and the `X-Ez-Batch-Id`
  header) and one `ikey` per point derived from it (`EzStat.batch_ikey`); every point carries the
  second it was recorded (`t`). A retry re-sends the same bytes, so a partly stored batch is not
  stored twice.
- Retries: 429, 502, 503, 504, timeouts and network errors (also after the request was written),
  with exponential backoff and jitter (`EzStat.backoff_seconds`: 0.5 s base, 30 s cap,
  `Retry-After` honoured), at most 5 tries (`max_tries:`). Other 4xx answers are not retried. A
  batch put back by a flush budget keeps its bytes and its tries.
- `on_drop:` and `client.dropped` for points dropped when the 10,000-point buffer is full;
  `stats[:dropped]` as before.
- A request never waits longer than the client's `timeout`, also inside `flush`.
- Alert delay can be up to the flush interval; use fast mode for alert-critical keys.
- Flush times are randomized by up to 20% to spread load.
- Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.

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
