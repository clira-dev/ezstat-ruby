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

## Batching (optional)

By default each `count` and `value` call sends one request, exactly as before.

Turn on batching to send many points in one request:

```ruby
client = EzStat::Client.new("your_api_key_here", batch: true)
```

With batching on:

- Points are kept in memory and sent together. A batch is sent when it holds 100 points,
  when it reaches 7 KB, or when its oldest point is one second old, whichever comes first.
- Points still waiting are sent when your program exits normally. Call `client.close` to
  send them yourself, for example when a worker shuts down, or `client.flush` to send them
  now and keep going.
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped and counted.
- A batch is sent again only when nothing from it was stored: when the server answers 503 or
  429 with a `Retry-After` header (the client waits that long, up to 300 seconds, plus up to
  one second), or when the connection could not be opened. Only a failure to connect is
  retried besides those two answers. Each batch is tried at most three times. A batch that
  timed out or lost its connection is not sent again, because it may already be stored.
- `count` and `value` return `true` when the point is queued.
- `client.stats` returns how many points were sent, failed and dropped. With batching off
  `sent` counts the points the server answered with HTTP 200; with batching on it counts the
  points the server accepted.
- Your API key never appears in an error message or a log line. To get one line for each
  batch or point that could not be sent, pass `logger:`, any object with a `warn` method,
  such as `Logger.new($stderr)` or `Rails.logger`. Without it, nothing is logged.

Good to know:

- The server stores a batch whole or not at all. The client checks each stat name and number
  before queueing it, so one invalid point does not hold back the others; `count` and
  `value` return `false` for a point they refuse. Use each stat name for one kind of point:
  counts or values.
- Each point is timed when its batch arrives, normally within about a second of the call.
- Create one client and reuse it. If a process stops without exiting normally, for example
  when it is killed, the points still waiting in it are lost.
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

### `EzStat::Client.new(api_key, timeout: 5, batch: false, logger: nil, base_url: EzStat::Client::DEFAULT_BASE_URL, keepalive: true)`

Create a new EzStat client.

- `api_key` (String): Your EzStat API key
- `timeout` (Integer, optional): Request timeout in seconds, for each request with batching
  on or off. Defaults to 5. A timeout of 0 or less means no request timeout and a 5 second
  budget for `flush` and `close`.
- `batch` (Boolean, optional): Send points in batches (see above). Defaults to `false`.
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
- No external dependencies (uses stdlib only)

## License

MIT
