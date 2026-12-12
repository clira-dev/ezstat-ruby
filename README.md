# EzStat Ruby SDK

Simple stat tracking for your Ruby applications.

## Installation

Add this line to your application's Gemfile:

```ruby
gem 'ezstat'
```

Or install it yourself:

```bash
gem install ezstat
```

## Usage

```ruby
require 'ezstat'

# Initialize with your API key
client = EzStat::Client.new("your_api_key_here")

# Track counts (increment by 1)
client.count("page_views")
client.count("api_requests")

# Track counts with increment
client.count("user_signups", 5)

# Track values
client.value("load_time", 42.5)
client.value("response_size", 1024)
client.value("temperature", 23.7)
```

## Rails Example

```ruby
# config/initializers/ezstat.rb
$ezstat = EzStat::Client.new(ENV['EZSTAT_API_KEY'])

# app/controllers/application_controller.rb
class ApplicationController < ActionController::Base
  def track_page_view
    $ezstat.count("page_views")
  end
end
```

## Batching (on by default)

Since 0.4.0, `count` and `value` keep points in memory and send them together from a
background thread. To send each point in its own request, as 0.2 did by default:

```ruby
client = EzStat::Client.new("your_api_key_here", batch: false) # or batching: false
```

With batching on:

- A batch is sent when it holds 1,000 points or 64 KiB of JSON, or when its oldest point has
  waited the flush interval (10 seconds by default), whichever comes first. The timed wait is
  spread by `flush_jitter:` (default 0.2): each timed flush waits the flush interval times a
  factor drawn between 0.8 and 1.2, drawn again for every flush, so processes started together
  do not all flush at the same moment. A full batch never waits and is never jittered. A request
  never carries more than 1,000 points (the server takes at most 1000 points or 1,000,000 bytes
  per request) or 64 KiB of JSON; more points are split.
- Points still waiting are sent when your program exits normally. Call `client.close` to
  send them yourself, for example when a worker shuts down, or `client.flush` to send them
  now and keep going.
- A batch of 10 points or more is compressed with zstd (level 3) when the `zstd-ruby` gem is
  installed; smaller batches, and every batch without the gem, go uncompressed. If the server
  answers 415, or 400 to a compressed body, the same batch is sent again uncompressed and the
  client stops compressing. `compress: false` turns compression off.
- Each point carries the second it was recorded (`t`). Each batch carries one batch id
  (`"batch": "<sender>:<seq>"`, also sent as the `X-Ez-Batch-Id` header), and each point an
  `ikey` derived from it. A retry sends the same bytes, so a batch that was partly stored before
  an error is not stored twice.
- A batch is retried on 502 and 504, on a timeout and on a lost or refused connection (also after
  the request was written: the same bytes go again, so nothing is stored twice), with exponential
  backoff and jitter. A 429 or 503 with a usable `Retry-After`
  header (seconds or an HTTP date, honoured up to 300 seconds) is retried after that wait. A 429
  or 503 without one is retried with the same backoff; if the last try is still refused, the
  batch does not count as failed and is not lost: its points go back to the front of the buffer
  (original order, original `t`) and leave again later as normal batches, after a pause (the
  capped backoff). They are dropped, and counted as dropped, only if the 10,000-point buffer is
  full. An answer whose body says "do not retry"
  (any case) is final whatever its status, even with `Retry-After`. Each batch is tried at most
  five times (`max_tries:`). Any other answer, 4xx included, is not retried.
- Adaptive batch size: if a batch of more than 100 points gets a 429 with `Retry-After`, the
  client lowers its batch cap (`client.batch_points_cap`, 1,000 at first) to 100 for the rest of
  its life and puts that batch's points back at the front of the buffer, in order and with their
  original `t`. They go out again as new batches of at most 100 points; they are not counted as
  failed. A 429 for a batch of 100 points or fewer is retried as usual with the same bytes. The
  buffer bound still applies.
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped, counted in `client.stats[:dropped]` (also `client.dropped`), and passed
  to `on_drop:` as `on_drop.call(n, total)` when you set it.
- `count` and `value` return `true` when the point is queued.
- `client.stats` returns how many points were sent, failed and dropped. With batching off
  `sent` counts the points the server answered with HTTP 200; with batching on it counts the
  points the server accepted.
- Your API key never appears in an error message or a log line. To get one line for each
  batch or point that could not be sent, pass `logger:`, any object with a `warn` method,
  such as `Logger.new($stderr)` or `Rails.logger`. Without it, nothing is logged.

### Flush interval and fast mode

A batch goes out when its oldest waiting point has waited the flush interval. By default that
wait is spread by jitter: the client waits the interval times a factor drawn between 0.8 and
1.2 (10 seconds becomes 8 to 12 seconds, fast mode 0.8 to 1.2 seconds), drawn again for every
flush, so clients started together do not flush in lockstep. Pass `flush_jitter: 0` for exactly
the interval.

- The default is 10 seconds. Pass `flush_interval:` (seconds, may be a float) to set another
  one for a client.
- An interval above 30 seconds is clamped to 30 seconds. Zero, a negative number and anything
  that is not a number mean the default of 10 seconds.
- `fast: true` uses a 1 second interval. An explicit `flush_interval:` wins over `fast:`, even
  when it is not a usable number (and then means the 10 second default).
- The 30 second cap applies to the interval, not to the jittered wait: a 30 second interval may
  wait up to 36 seconds.
- A batch that fills up (1,000 points or 64 KiB of JSON), `flush`, `close` and the exit flush
  are never delayed or jittered; neither are retries.

```ruby
client = EzStat::Client.new("your_api_key_here", flush_interval: 5) # 5 s, at most 30
client = EzStat::Client.new("your_api_key_here", fast: true)         # 1 s
client = EzStat::Client.new("your_api_key_here", flush_jitter: 0)   # exactly the interval
```

- Alert delay can be up to the flush interval (plus up to 20% from jitter); use fast mode for
  alert-critical keys.
- Flush times are randomized by up to 20% to spread load.
- Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.

Good to know:

- The server stores a batch whole or not at all. The client checks each stat name and number
  before queueing it, so one invalid point does not hold back the others; `count` and
  `value` return `false` for a point they refuse. Use each stat name for one kind of point:
  counts or values.
- Each point is timed when it is recorded (whole seconds, from this machine's clock).
- Create one client and reuse it. If a process stops without exiting normally, for example
  when it is killed, the points still waiting in it are not sent unless
  flush or close is called.
- The exit flush spends about `timeout` seconds, and a request already under way finishes
  within its own timeout; what could not be sent in that time is counted failed. Without a
  `logger:`, it then writes one line to standard error with the number of points only.
- Ruby runs `at_exit` hooks last in, first out, and the client's own hook is registered when
  the first batch client is made. A hook your program registered before that runs after the
  flush, so the points it records are refused: create the client first, or call `close`
  yourself in the hook.
- A client can be marshalled; the copy starts empty and sends one point per request.
- The per-point path (batching off) uses `timeout` as the open and read timeout of each
  request; a timeout of 0 or less means no request timeout, as with batching.
- A process started with `fork`, such as a web server worker, starts with an empty queue and
  its own counts: it sends only the points it records itself.

## Connections

Without batching, each client keeps up to 8 idle connections to the API and reuses them, so a
program that records many points does not pay for a new TCP and TLS connection each time. An idle
connection is closed after 15 seconds, before a server's own idle limit, and a connection the
server has closed is never picked. `client.close` closes the idle ones; the client still works
afterwards. Pass `keepalive: false` for a new connection per point. Proxies come from the
environment (`http_proxy`, `NO_PROXY`), as Net::HTTP reads them.

If a reused connection breaks after the request was written, the point may already be stored, so
it is not sent again: the call returns `false` and is counted in `stats[:failed]`. A child process
made with `fork` opens its own connections and never uses its parent's.

## Endpoint

The default base URL is the batch endpoint `https://api.ezstat.dev/api/ez` (a trailing slash is
ignored). Without batching a point is posted to `https://api.ezstat.dev/ez`. Any other base URL is
used as given for both; one that only routes `/api/ez` needs a base URL that does not end in it.

## API

### `EzStat::Client.new(api_key, timeout: 5, batch: true, logger: nil, base_url: EzStat::Client::DEFAULT_BASE_URL, keepalive: true, batching: nil, compress: true, max_tries: 5, backoff_base: 0.5, on_drop: nil, flush_interval: (not given), fast: false, flush_jitter: 0.2)`

Create a new EzStat client.

- `api_key` (String): Your EzStat API key
- `timeout` (Integer, optional): Request timeout in seconds, for each request with batching
  on or off. Defaults to 5. A timeout of 0 or less means no request timeout and a 5 second
  budget for `flush` and `close`.
- `batch` (Boolean, optional): Send points in batches (see above). Defaults to `true`.
- `batching` (Boolean, optional): Same as `batch`; wins when both are given.
- `compress` (Boolean, optional): zstd for batches of 10 points or more. Defaults to `true`.
- `max_tries` (Integer, optional): Tries per batch, the first included. Defaults to 5; at most 20.
- `backoff_base` (Float, optional): Base of the retry backoff in seconds. Defaults to 0.5.
- `on_drop` (optional): Called as `on_drop.call(n, total)` when the buffer is full and its
  oldest point is dropped. It must not block.
- `flush_interval` (Numeric, optional): Seconds a point waits before its batch is sent (see
  "Flush interval and fast mode"). Defaults to 10; above 30 it is clamped to 30, and zero, a
  negative number or a non-number means 10.
- `fast` (Boolean, optional): Use a 1 second flush interval. Defaults to `false`; an explicit
  `flush_interval` wins over it.
- `flush_jitter` (Float, optional): Spread of the timed flush. Each timed flush waits the
  interval in use times a factor drawn from `[1 - flush_jitter, 1 + flush_jitter]`, again for
  every flush. Defaults to 0.2 (8 s to 12 s at the default interval, 0.8 s to 1.2 s in fast
  mode); `0` turns it off (exactly the interval); values above 0.5 count as 0.5.
- `keepalive` (Boolean, optional): Without batching, reuse connections (see "Connections").
  Defaults to `true`; `false` opens a new connection for every point, as 0.2.1 did.
- `logger` (optional): With batching on, receives one line through `warn` for each batch or
  point that could not be sent. Defaults to none.
- `base_url` (String, optional): Where points are sent, for example a test server. Defaults to
  the EzStat API.

### `client.count(stat, count = 1)`

Increment a stat by a count.

- `stat` (String): Stat name
- `count` (Integer, optional): Amount to increment. Defaults to 1.
- Returns: `true` on success, `false` on error. With batching on: `true` when the point is queued.

### `client.value(stat, value)`

Record a value for a stat.

- `stat` (String): Stat name
- `value` (Numeric): Value to record
- Returns: `true` on success, `false` on error. With batching on: `true` when the point is queued.

### `client.flush(timeout: nil)`

With batching on: sends every queued point now, for up to `timeout` seconds (defaults to the
client's timeout). It never waits longer: it does not queue behind the background sender
past that, it does not sleep out a `Retry-After` past that, and a batch it could not start
stays queued at the front. A request already under way ends at its own timeout.

### `client.close`

With batching on: sends the points still waiting, then stops. After `timeout` seconds it
starts no new request; a request already under way may finish, and points still waiting are
counted as failed. Points recorded after `close` are refused. Calling it again does nothing.

### `client.stats`

Returns a Hash with the number of points `:sent`, `:failed` and `:dropped` so far.

## Error Handling

The SDK fails silently by design - tracking errors should never crash your app. All methods return `true` on success and `false` on failure. With batching on, `true` means the point is queued; `client.stats` shows what happened to it.

```ruby
success = client.count("page_views")
unless success
  # Handle error (optional)
end
```

## Requirements

- Ruby 2.5+
- No required dependencies (stdlib only); the optional `zstd-ruby` gem enables compression

## License

MIT
