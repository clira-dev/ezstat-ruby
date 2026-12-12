# 0.4.0: batching on by default. A small HTTP server on 127.0.0.1 plays the engine: it parses
# batch JSON (zstd bodies through the zstd command), keeps (stat, t, ikey) unique as the
# engine's ikey dedupe does, and injects faults. Nothing leaves the machine.
require 'minitest/autorun'
require 'socket'
require 'json'
require 'open3'
require 'uri'
require_relative '../lib/ezstat'

ZSTD_CLI = system('zstd --version > /dev/null 2>&1')

class EngineMock
  attr_reader :port, :requests, :stored, :dups, :lock

  # fault: nil or lambda(req_no, req) -> nil (normal), [:status, code, headers],
  # [:partial503] (store the first half, answer 503), [:store_then_drop] (store all, no answer),
  # [:hang]
  def initialize(fault = nil)
    @fault = fault
    @server = TCPServer.new('127.0.0.1', 0)
    @port = @server.addr[1]
    @requests = []
    @stored = {}
    @dups = 0
    @lock = Mutex.new
    @thread = Thread.new { accept_loop }
  end

  def url
    "http://127.0.0.1:#{@port}/api/ez"
  end

  def stop
    @thread.kill
    @server.close
  rescue IOError
    nil
  end

  def wait_for(n, limit = 10)
    stop_at = Time.now + limit
    sleep 0.02 until @lock.synchronize { @requests.size } >= n || Time.now > stop_at
  end

  private

  def accept_loop
    loop { Thread.new(@server.accept) { |s| serve(s) } }
  rescue IOError, Errno::EBADF
    nil
  end

  def store(points)
    points.each do |p|
      key = [p['stat'], p['t'], p['ikey']]
      if p['ikey'] && @stored.key?(key)
        @dups += 1
      else
        @stored[key] = p
      end
    end
  end

  def serve(sock)
    loop do
      line = sock.gets
      return if line.nil?

      headers = {}
      while (h = sock.gets) && h != "\r\n"
        name, value = h.split(':', 2)
        headers[name.downcase] = value.to_s.strip
      end
      raw = sock.read(headers['content-length'].to_i).to_s
      text = raw
      if headers['content-encoding'] == 'zstd'
        text, = Open3.capture2('zstd', '-d', '-c', '-q', stdin_data: raw, binmode: true)
      end
      req = { line: line, headers: headers, raw: raw, text: text, at: Time.now }
      req[:json] = (JSON.parse(text) rescue nil) if headers['content-type'] == 'application/json'
      n = @lock.synchronize { @requests << req; @requests.size }
      action = @fault&.call(n, req)
      points = req[:json] ? req[:json]['data'] : nil
      if action.nil? || action[0] == :store_then_drop
        @lock.synchronize { store(points) } if points
        return sock.close if action
        answer(sock, 200)
      elsif action[0] == :partial503
        @lock.synchronize { store(points.first(points.size / 2)) } if points
        answer(sock, 503, action[1] || { 'Retry-After' => '0' })
      elsif action[0] == :hang
        sleep 5
        return sock.close
      else
        answer(sock, action[1], action[2] || {})
      end
    end
  rescue IOError, SystemCallError
    nil
  end

  def answer(sock, code, extra = {})
    payload = code == 200 ? '{"status":"ok"}' : '{"status":"error"}'
    more = extra.map { |k, v| "#{k}: #{v}\r\n" }.join
    sock.write("HTTP/1.1 #{code} X\r\nContent-Type: application/json\r\nContent-Length: #{payload.bytesize}\r\n#{more}\r\n#{payload}")
  end
end

# Answers every request with `code` and a body saying "Do Not Retry" (mixed case).
class DoNotRetryServer
  attr_reader :requests

  def initialize(code, headers)
    @code = code
    @headers = headers
    @requests = []
    @server = TCPServer.new('127.0.0.1', 0)
    @thread = Thread.new do
      loop { Thread.new(@server.accept) { |s| serve(s) } }
    rescue IOError, Errno::EBADF
      nil
    end
  end

  def url
    "http://127.0.0.1:#{@server.addr[1]}/api/ez"
  end

  def stop
    @thread.kill
    @server.close
  rescue IOError
    nil
  end

  private

  def serve(sock)
    loop do
      return if sock.gets.nil?

      len = 0
      while (h = sock.gets) && h != "\r\n"
        len = h.split(':', 2)[1].to_i if h.downcase.start_with?('content-length')
      end
      sock.read(len)
      @requests << true
      body = '{"status":"error","msg":"outcome unknown, Do Not Retry, status unknown"}'
      more = @headers.map { |k, v| "#{k}: #{v}\r\n" }.join
      sock.write("HTTP/1.1 #{@code} X\r\nContent-Type: application/json\r\nContent-Length: #{body.bytesize}\r\n#{more}\r\n#{body}")
    end
  rescue IOError, SystemCallError
    nil
  end
end

class Batching04Test < Minitest::Test
  KEY = 'loadtest-sdk04'.freeze
  IKEY_RE = /\A[A-Za-z0-9_-]{1,32}\z/

  def setup
    @servers = []
    @clients = []
    @saved_zstd = EzStat.instance_variable_get(:@zstd) if EzStat.instance_variable_defined?(:@zstd)
    if ZSTD_CLI
      EzStat.instance_variable_set(:@zstd, lambda { |data|
        out, = Open3.capture2('zstd', '-3', '-c', '-q', stdin_data: data, binmode: true)
        out
      })
    end
  end

  def teardown
    @clients.each { |c| c.close rescue nil }
    @servers.each(&:stop)
    EzStat.remove_instance_variable(:@zstd) if EzStat.instance_variable_defined?(:@zstd)
    EzStat.instance_variable_set(:@zstd, @saved_zstd) if @saved_zstd
  end

  def make(fault = nil, **opts)
    server = EngineMock.new(fault)
    @servers << server
    opts[:timeout] = 3 unless opts.key?(:timeout)
    client = EzStat::Client.new(KEY, base_url: server.url, **opts)
    @clients << client
    [client, server]
  end

  def batch_requests(server)
    server.lock.synchronize { server.requests.select { |r| r[:json] } }
  end

  # The 64 KiB body cap normally binds long before 1,000 points; lifting it for one test shows
  # the point cap on its own. The constant is back before the block returns.
  def with_body_cap(bytes)
    klass = EzStat::Client
    old = klass.const_get(:MAX_BATCH_BYTES)
    klass.send(:remove_const, :MAX_BATCH_BYTES)
    klass.const_set(:MAX_BATCH_BYTES, bytes)
    yield
  ensure
    klass.send(:remove_const, :MAX_BATCH_BYTES)
    klass.const_set(:MAX_BATCH_BYTES, old)
  end

  def interval_of(client)
    client.instance_variable_get(:@flush_interval)
  end

  def test_version_is_041
    assert_equal '0.4.2', EzStat::VERSION
  end

  # S1 asserted 0.4.0 here; the merge keeps S9's version, so what ships is 0.4.1: in the
  # constant, in the User-Agent and in the gemspec.
  def test_version_is_the_shipped_one
    assert_equal '0.4.2', EzStat::VERSION
    assert_equal 'ezstat-ruby/0.4.2', EzStat::Client::USER_AGENT
    spec = Gem::Specification.load(File.expand_path('../ezstat.gemspec', __dir__))
    assert_equal '0.4.2', spec.version.to_s
  end

  def test_batching_is_on_by_default_and_registered_for_exit
    c, server = make
    assert c.instance_variable_get(:@batch)
    assert EzStat.instance_variable_get(:@batch_clients).key?(c), 'close at exit'
    3.times { assert c.count('a') }
    assert_equal 0, server.requests.size, 'nothing sent before a trigger'
    c.close
    reqs = batch_requests(server)
    assert_equal 1, reqs.size
    assert_equal 3, reqs[0][:json]['data'].size
  end

  def test_opt_out_sends_each_point
    %i[batch batching].each do |name|
      c, server = make(nil, name => false)
      assert c.count('a')
      assert c.value('b', 1.5)
      assert_equal 2, server.requests.size, name.to_s
      assert server.requests.all? { |r| r[:headers]['content-type'] =~ /form/ }, name.to_s
    end
  end

  def test_early_flush_at_1000_points
    with_body_cap(10_000_000) do
      c, server = make
      1000.times { c.count('thousand') }
      server.wait_for(1, 2)
      reqs = batch_requests(server)
      assert_equal 1, reqs.size, 'a full batch goes out without waiting for the timer'
      assert_equal 1000, reqs[0][:json]['data'].size
    end
  end

  def test_default_flush_interval_is_ten_seconds
    assert_equal 10.0, EzStat::Client::FLUSH_INTERVAL
    c, server = make
    assert_equal 10.0, interval_of(c)
    c.count('ten')
    sleep 0.5
    assert_equal 0, server.requests.size, 'the 10 s timer has not fired yet'
  end

  def test_flush_interval_option_is_honoured
    # S1 measured exactly the interval; the merged client jitters the wait by default, so this
    # one runs with flush_jitter: 0 to keep measuring the interval itself.
    c, server = make(nil, flush_interval: 0.4, flush_jitter: 0)
    assert_equal 0.4, interval_of(c)
    t0 = Time.now
    c.count('timer')
    sleep 0.25
    assert_equal 0, server.requests.size, 'not sent before the interval'
    server.wait_for(1, 3)
    assert_equal 1, batch_requests(server).size
    gap = server.requests[0][:at] - t0
    # Exactly the interval, with no jitter: never early, and not stretched either.
    assert_operator gap, :>=, 0.35
    assert_operator gap, :<, 1.5
  end

  # S9 asserted the 2 s of 0.4.0 with flush_jitter: 0; the merged default interval is 10 s, so
  # this one waits the 10 s default with the jitter off (jitter041_test.rb covers the 8-12 s band).
  def test_flush_after_the_interval_with_jitter_off
    c, server = make(nil, flush_jitter: 0)
    assert_equal 10.0, interval_of(c)
    t0 = Time.now
    c.count('timer')
    sleep 1.0
    assert_equal 0, server.requests.size, 'not sent before the interval'
    server.wait_for(1, 12)
    assert_equal 1, batch_requests(server).size
    gap = server.requests[0][:at] - t0
    # Exactly the interval, with no jitter: never early, and not stretched either.
    assert_operator gap, :>=, 9.9
    assert_operator gap, :<, 10.8
  end

  def test_flush_interval_above_thirty_seconds_is_clamped
    assert_equal 30.0, EzStat::Client::MAX_FLUSH_INTERVAL
    { 1 => 1.0, 29.5 => 29.5, 30 => 30.0, 30.5 => 30.0, 31 => 30.0, 60 => 30.0, 3600 => 30.0 }
      .each do |given, want|
      c, = make(nil, flush_interval: given)
      assert_equal want, interval_of(c), "flush_interval: #{given}"
    end
  end

  def test_zero_negative_and_non_numeric_intervals_mean_the_default
    [0, 0.0, -1, -0.5, '5', 'abc', nil, true, false, Float::NAN, Complex(1, 0), [1]].each do |given|
      c, = make(nil, flush_interval: given)
      assert_equal 10.0, interval_of(c), "flush_interval: #{given.inspect}"
    end
  end

  def test_fast_mode_uses_one_second
    assert_equal 1.0, EzStat::Client::FAST_FLUSH_INTERVAL
    # Jitter off, so the gap below measures the 1 s interval itself (with the default 0.2 the
    # wait is 0.8 s to 1.2 s).
    c, server = make(nil, fast: true, flush_jitter: 0)
    assert_equal 1.0, interval_of(c)
    t0 = Time.now
    c.count('fast')
    sleep 0.6
    assert_equal 0, server.requests.size, 'not sent before 1 s'
    server.wait_for(1, 3)
    assert_equal 1, batch_requests(server).size
    gap = server.requests[0][:at] - t0
    assert_operator gap, :>=, 0.9
    assert_operator gap, :<, 2.5
  end

  def test_an_explicit_interval_wins_over_fast_mode
    c, = make(nil, fast: true, flush_interval: 0.25)
    assert_equal 0.25, interval_of(c)
    # An explicit option wins even when it is not a usable number: then it means the default.
    c2, = make(nil, fast: true, flush_interval: 0)
    assert_equal 10.0, interval_of(c2)
    c3, = make(nil, fast: true, flush_interval: 60)
    assert_equal 30.0, interval_of(c3)
  end

  def test_explicit_flush_and_close_still_send
    c, server = make
    5.times { c.count('f') }
    assert_equal 0, server.requests.size, 'nothing sent before a trigger'
    c.flush
    assert_equal 5, batch_requests(server).sum { |r| r[:json]['data'].size }
    assert_equal 5, c.stats[:sent]
    c2, s2 = make
    3.times { c2.count('c') }
    assert_equal 0, s2.requests.size, 'nothing sent before a trigger'
    c2.close
    assert_equal 3, batch_requests(s2).sum { |r| r[:json]['data'].size }
  end

  def test_no_request_carries_more_than_1000_points
    c, server = make
    2500.times { |i| c.value('split', i) }
    c.close
    sizes = batch_requests(server).map { |r| r[:json]['data'].size }
    assert_equal 2500, sizes.sum
    assert sizes.all? { |n| n <= 1000 }, sizes.inspect
    # With the body cap lifted, the point cap alone splits 2,500 into 1,000 + 1,000 + 500.
    with_body_cap(10_000_000) do
      c2, s2 = make
      2500.times { |i| c2.value('split2', i) }
      c2.close
      sizes2 = batch_requests(s2).map { |r| r[:json]['data'].size }
      assert_equal [500, 1000, 1000], sizes2.sort, sizes2.inspect
    end
  end

  def test_early_flush_at_64_kib_still_holds
    c, server = make
    # Points big enough that 64 KiB of body is reached long before 1,000 points.
    500.times { |i| c.value('big' + ('x' * 100), i) }
    server.wait_for(1, 2)
    assert_operator batch_requests(server).size, :>=, 1, 'a full body goes out without waiting for the timer'
    c.close
    reqs = batch_requests(server)
    assert_equal 500, reqs.sum { |r| r[:json]['data'].size }
    reqs.each do |r|
      assert_operator r[:text].bytesize, :<=, 64 * 1024, 'no request carries more than 64 KiB of JSON'
      assert_operator r[:json]['data'].size, :<=, 1000
    end
  end

  def test_t_is_the_recording_second_and_a_retry_keeps_it
    fault = ->(n, _r) { n == 1 ? [:status, 502] : nil }
    c, server = make(fault, backoff_base: 0.01)
    first_at = Time.now.to_i
    c.count('first')
    sleep 1.1
    second_at = Time.now.to_i
    c.count('second')
    c.flush(timeout: 5)
    reqs = server.requests
    assert_equal 2, reqs.size
    data = reqs[0][:json]['data']
    assert_equal %w[first second], data.map { |p| p['stat'] }
    assert_operator data[0]['t'], :<, data[1]['t'], 'each point keeps the second it was recorded'
    assert_in_delta first_at, data[0]['t'], 1
    assert_in_delta second_at, data[1]['t'], 1
    assert_equal data, reqs[1][:json]['data'], 'the retry re-sends the same t, ikeys and token'
  end

  def test_compression_threshold
    skip 'zstd command not installed' unless ZSTD_CLI
    c, server = make
    9.times { c.count('nine') }
    c.flush
    10.times { c.count('ten') }
    c.flush
    reqs = batch_requests(server)
    assert_equal 2, reqs.size
    assert_nil reqs[0][:headers]['content-encoding'], '9 points go plain'
    assert_equal 'zstd', reqs[1][:headers]['content-encoding'], '10 points are compressed'
    assert_equal 10, reqs[1][:json]['data'].size
    single, s2 = make(nil, batch: false)
    single.count('one')
    assert_nil s2.requests[0][:headers]['content-encoding']
  end

  def test_compress_false_never_compresses
    c, server = make(nil, compress: false)
    20.times { c.count('plain') }
    c.flush
    assert_nil batch_requests(server)[0][:headers]['content-encoding']
  end

  def test_415_and_400_fall_back_to_plain
    skip 'zstd command not installed' unless ZSTD_CLI
    [415, 400].each do |code|
      fault = ->(_n, req) { req[:headers]['content-encoding'] == 'zstd' ? [:status, code] : nil }
      c, server = make(fault)
      12.times { c.count('fb') }
      c.flush
      12.times { c.count('fb2') }
      c.flush
      reqs = server.requests
      assert_equal 3, reqs.size, "#{code}: zstd, then plain twice"
      assert_equal 'zstd', reqs[0][:headers]['content-encoding']
      assert_nil reqs[1][:headers]['content-encoding']
      assert_equal reqs[0][:text], reqs[1][:text], 'same JSON, same token and ikeys'
      assert_nil reqs[2][:headers]['content-encoding'], 'compression stays off'
      assert_equal 24, c.stats[:sent]
      assert_equal 24, server.stored.size
    end
  end

  def test_retry_classification
    [502, 504].each do |code|
      fault = ->(n, _r) { n == 1 ? [:status, code] : nil }
      c, server = make(fault, backoff_base: 0.01)
      c.count('r')
      c.flush(timeout: 5)
      assert_equal 2, server.requests.size, "#{code} is retried"
      assert_equal 1, c.stats[:sent]
    end
    [429, 503].each do |code|
      fault = ->(n, _r) { n == 1 ? [:status, code, { 'Retry-After' => '1' }] : nil }
      c, server = make(fault, backoff_base: 0.01)
      c.count('r')
      c.flush(timeout: 5)
      assert_equal 2, server.requests.size, "#{code} with Retry-After is retried"
      assert_equal 1, c.stats[:sent]
    end
    [400, 401, 403, 404, 409, 413, 422].each do |code|
      fault = ->(_n, _r) { [:status, code] }
      c, server = make(fault, backoff_base: 0.01)
      c.count('r')
      c.flush(timeout: 5)
      assert_equal 1, server.requests.size, "#{code} is not retried"
      assert_equal 1, c.stats[:failed]
    end
  end

  def test_bare_429_and_503_are_retried_and_stored_once
    [429, 503].each do |code|
      c, server = make(->(n, _r) { n <= 2 ? [:status, code] : nil }, backoff_base: 0.01)
      c.count('r')
      c.count('r2')
      c.flush(timeout: 5)
      assert_equal 3, server.requests.size, "#{code} without Retry-After is retried"
      assert_equal 2, c.stats[:sent]
      assert_equal 0, c.stats[:failed]
      assert_equal 2, server.stored.size
      assert_equal 0, server.dups
    end
  end

  # Takes the first batch by hand (no background sender) and delivers it against a stub that
  # answers `code` without Retry-After until `down` is cleared.
  def bare_requeue_run(code, points = 3)
    down = [true]
    c, server = make(->(_n, _r) { down[0] ? [:status, code] : nil }, backoff_base: 0.01, flush_interval: 30)
    c.instance_variable_set(:@stop, true)
    points.times { |i| c.value('q', i) }
    lock = c.instance_variable_get(:@lock)
    batch = lock.synchronize { c.__send__(:take_batch_locked) }
    ts = batch.entries.map { |e| e[1][/"t":(\d+)/, 1] }
    result = c.__send__(:deliver, batch, nil)
    [c, server, down, result, ts]
  end

  def test_bare_503_and_429_that_never_recover_go_back_into_the_buffer
    [503, 429].each do |code|
      c, server, down, result, ts = bare_requeue_run(code)
      assert_equal :requeued, result
      assert_equal 5, server.requests.size, 'five tries in all'
      st = c.stats
      assert_equal 0, st[:failed]
      assert_equal 0, st[:sent]
      assert_equal 0, st[:dropped]
      buf = c.instance_variable_get(:@buffer)
      assert_equal 3, buf.size
      assert_equal ts, buf.map { |e| e[1][/"t":(\d+)/, 1] }, 't kept'
      assert_equal [0, 1, 2], buf.map { |e| e[1][/"value":(\d+)/, 1].to_i }, 'original order'
      assert_equal 1000, c.batch_points_cap, 'cap not lowered without Retry-After'
      assert_operator c.instance_variable_get(:@not_before), :>, c.__send__(:monotonic), 'client waits before sending again'
      down[0] = false
      c.flush(timeout: 10)
      assert_equal 3, c.stats[:sent]
      assert_equal 0, c.stats[:failed]
      assert_equal 3, server.stored.size
      assert_equal 0, server.dups
    end
  end

  def test_bare_requeue_overflow_drops_only_the_oldest
    dropped = []
    c, = make(nil, flush_interval: 30, on_drop: ->(n, _t) { dropped << n })
    c.instance_variable_set(:@stop, true)
    with_body_cap(10_000_000) do
      10.times { |i| c.value('b', i) }
      batch = c.instance_variable_get(:@lock).synchronize { c.__send__(:take_batch_locked) }
      9_995.times { |i| c.value('b', 10 + i) }
      c.__send__(:requeue_batch, batch, false)
    end
    assert_equal 5, c.stats[:dropped]
    assert_equal 5, dropped.sum
    assert_equal 0, c.stats[:failed]
    buf = c.instance_variable_get(:@buffer)
    assert_equal 10_000, buf.size
    assert_equal 5, buf.first[1][/"value":(\d+)/, 1].to_i, 'the oldest five were dropped'
    assert_equal 1000, c.batch_points_cap
  end

  def test_do_not_retry_503_with_a_body_is_final_with_one_request
    server = DoNotRetryServer.new(503, {})
    @servers << server
    c = EzStat::Client.new(KEY, base_url: server.url, timeout: 3, backoff_base: 0.01)
    @clients << c
    c.count('r')
    c.flush(timeout: 5)
    assert_equal 1, server.requests.size
    assert_equal 1, c.stats[:failed]
  end

  def test_bare_retries_do_not_storm
    c, server = make(->(_n, _r) { [:status, 503] }, backoff_base: 0.05, flush_interval: 30)
    c.count('s')
    c.flush(timeout: 4.5)
    times = server.requests.map { |r| r[:at] }
    assert_operator times.size, :>=, 6, 'a second round started after the longer wait'
    assert_operator times.size, :<=, 15
    gaps = times.each_cons(2).map { |x, y| y - x }
    assert_operator gaps[4], :>, gaps[0], 'the waits grow'
    assert_equal 0, c.stats[:failed]
  end

  def test_429_and_503_with_a_date_retry_after_are_retried
    date = (Time.now + 1).httpdate
    [429, 503].each do |code|
      fault = ->(n, _r) { n == 1 ? [:status, code, { 'Retry-After' => date }] : nil }
      c, server = make(fault, backoff_base: 0.01)
      c.count('r')
      c.flush(timeout: 5)
      assert_equal 2, server.requests.size
      assert_equal 1, c.stats[:sent]
    end
  end

  def test_do_not_retry_body_is_final
    [nil, { 'Retry-After' => '0' }].each do |headers|
      [429, 502, 503, 504].each do |code|
        server = DoNotRetryServer.new(code, headers || {})
        @servers << server
        c = EzStat::Client.new(KEY, base_url: server.url, timeout: 3, backoff_base: 0.01)
        @clients << c
        c.count('r')
        c.flush(timeout: 5)
        assert_equal 1, server.requests.size, "#{code} #{headers.inspect}: do not retry is final"
        assert_equal 1, c.stats[:failed]
      end
    end
  end

  def test_timeout_and_dropped_connection_are_retried
    fault = ->(n, _r) { n == 1 ? [:store_then_drop] : nil }
    c, server = make(fault, backoff_base: 0.01)
    4.times { c.count('drop') }
    c.flush(timeout: 5)
    assert_equal 2, server.requests.size
    assert_equal 4, server.stored.size
    assert_equal 4, server.dups, 'the copy was recognised by its ikeys'
    fault = ->(n, _r) { n == 1 ? [:hang] : nil }
    c2, s2 = make(fault, backoff_base: 0.01, timeout: 0.5)
    c2.count('hang')
    c2.flush(timeout: 5)
    assert_equal 2, s2.requests.size
    assert_equal 1, c2.stats[:sent]
  end

  def test_retry_after_is_honoured
    fault = ->(n, _r) { n == 1 ? [:status, 429, { 'Retry-After' => '1' }] : nil }
    c, server = make(fault, backoff_base: 0.01)
    c.count('ra')
    c.flush(timeout: 5)
    assert_equal 2, server.requests.size
    gap = server.requests[1][:at] - server.requests[0][:at]
    assert_operator gap, :>=, 1.0
    assert_operator gap, :<, 2.5
  end

  def test_tries_are_capped
    c, server = make(->(_n, _r) { [:status, 502] }, backoff_base: 0.01, max_tries: 4)
    c.count('cap')
    c.flush(timeout: 10)
    assert_equal 4, server.requests.size
    assert_equal 1, c.stats[:failed]
    c2, s2 = make(->(_n, _r) { [:status, 502] }, backoff_base: 0.005)
    c2.count('cap5')
    c2.flush(timeout: 10)
    assert_equal 5, s2.requests.size, 'default is 5 tries'
  end

  def test_backoff_is_exponential_with_jitter_and_capped
    assert_in_delta 0.5, EzStat.backoff_seconds(1, 0.0), 1e-9
    assert_in_delta 1.0, EzStat.backoff_seconds(1, 1.0), 1e-9
    assert_in_delta 2.0, EzStat.backoff_seconds(2, 1.0), 1e-9
    assert_in_delta 4.0, EzStat.backoff_seconds(3, 1.0), 1e-9
    assert_in_delta 30.0, EzStat.backoff_seconds(20, 1.0), 1e-9
    assert_in_delta 15.0, EzStat.backoff_seconds(20, 0.0), 1e-9
  end

  def test_ikeys_and_token_are_the_same_on_every_try
    c, server = make(->(n, _r) { n <= 2 ? [:status, 502] : nil }, backoff_base: 0.01)
    30.times { |i| c.value('ik', i) }
    c.flush(timeout: 10)
    reqs = server.requests
    assert_equal 3, reqs.size
    assert_equal 1, reqs.map { |r| r[:text] }.uniq.size, 'every try sends the same JSON'
    token = reqs[0][:json]['batch']
    assert_match(/\A[0-9a-f]{32}:[1-9][0-9]*\z/, token)
    assert reqs.all? { |r| r[:headers]['x-ez-batch-id'] == token }
    ikeys = reqs[0][:json]['data'].map { |p| p['ikey'] }
    assert_equal 30, ikeys.uniq.size
    ikeys.each { |k| assert_match IKEY_RE, k }
    assert reqs[0][:json]['data'].all? { |p| p['t'].is_a?(Integer) }
    5.times { c.count('next') }
    c.flush
    t2 = server.requests.last[:json]['batch']
    assert_equal token.split(':')[0], t2.split(':')[0]
    assert_equal token.split(':')[1].to_i + 1, t2.split(':')[1].to_i
    assert_equal 'abcdefghijklmnopz-99', EzStat.batch_ikey('abcdefghijklmnop', 35, 99)
    assert_operator EzStat.batch_ikey('abcdefghijklmnop', 2**53 - 1, 999).size, :<=, 32
  end

  def test_overflow_is_counted_and_reported
    calls = []
    c, server = make(->(_n, _r) { [:hang] }, timeout: 1, on_drop: ->(n, total) { calls << [n, total] })
    c.count('first')
    # The sender is kept off the buffer, so the 10,000-point buffer alone decides what is
    # dropped and a 1,000-point batch never changes the count.
    send_lock = c.instance_variable_get(:@send_lock)
    send_lock.lock
    begin
      10_300.times { c.count('flood') }
    ensure
      send_lock.unlock
    end
    dropped = c.dropped
    assert_equal 10_301 - 10_000, dropped
    assert_equal 10_000, c.instance_variable_get(:@buffer).size
    assert_equal dropped, c.stats[:dropped]
    assert_equal dropped, calls.sum { |n, _| n }
    assert_equal dropped, calls.last[1]
    assert server
  end

  def test_partial_503_integration_no_dups_all_delivered
    # Every 3rd request stores half the batch and answers 503; every 7th stores it all and drops
    # the connection. The client must end with every point stored exactly once.
    fault = lambda do |n, _r|
      if (n % 3).zero? then [:partial503]
      elsif (n % 7).zero? then [:store_then_drop]
      end
    end
    c, server = make(fault, backoff_base: 0.01, timeout: 5)
    # Enough points for several batches of up to 1,000 points, so that the faults are hit.
    offered = 5000
    offered.times { |i| c.value("int#{i % 5}", i) }
    c.close
    stats = c.stats
    assert_equal offered, stats[:sent], 'acked'
    assert_equal 0, stats[:failed]
    assert_equal offered, server.stored.size, 'stored == offered'
    assert_operator server.dups, :>, 0, 'faults did cause resends'
    stored_values = server.stored.values.map { |p| p['value'] }.sort
    assert_equal (0...offered).to_a, stored_values.map(&:to_i), 'every point stored, none twice'
  end

  # --- adaptive batch cap -------------------------------------------------------------

  # 429 + Retry-After to any batch of more than 100 points, 200 to the rest.
  def big_batch_429(limit = 100)
    ->(_n, req) { req[:json] && req[:json]['data'].size > limit ? [:status, 429, { 'Retry-After' => '0' }] : nil }
  end

  def test_batch_over_the_cap_is_split_after_429_and_all_delivered
    c, server = make(big_batch_429, flush_interval: 30, backoff_base: 0.01)
    assert_equal 1000, c.batch_points_cap
    500.times { |i| c.value('big', i) }
    c.flush(timeout: 20)
    assert_equal 100, c.batch_points_cap
    st = c.stats
    assert_equal 500, st[:sent]
    assert_equal 0, st[:failed]
    assert_equal 0, st[:dropped]
    accepted = batch_requests(server).select { |r| r[:json]['data'].size <= 100 }
    assert_equal 5, accepted.size
    values = server.stored.values
    assert_equal 500, values.size
    assert_equal (0...500).to_a, values.map { |p| p['value'] }.sort, 'each value stored exactly once'
    assert_equal 0, server.dups
    assert values.all? { |p| p['t'].is_a?(Integer) && (Time.now.to_i - p['t']).abs < 30 }, 't kept'
    tokens = batch_requests(server).map { |r| r[:json]['batch'] }
    assert_equal tokens.size, tokens.uniq.size, 'new batches have new tokens'
    order = accepted.flat_map { |r| r[:json]['data'].map { |p| p['value'] } }
    assert_equal (0...500).to_a, order, 'original order kept'
  end

  def test_cap_stays_1000_without_such_a_429
    c, server = make(nil, flush_interval: 30)
    300.times { |i| c.value('ok', i) }
    c.flush(timeout: 10)
    assert_equal 1000, c.batch_points_cap
    assert_equal 300, server.stored.size
  end

  def test_429_for_exactly_100_points_does_not_lower_the_cap
    fault = ->(n, req) { req[:json] && n == 1 ? [:status, 429, { 'Retry-After' => '0' }] : nil }
    c, server = make(fault, flush_interval: 30, backoff_base: 0.01)
    100.times { |i| c.value('exact', i) }
    c.flush(timeout: 10)
    assert_equal 1000, c.batch_points_cap
    reqs = batch_requests(server)
    assert_equal 2, reqs.size
    assert_equal reqs[0][:text], reqs[1][:text], 'the same batch, same bytes'
    assert_equal 100, c.stats[:sent]
  end

  def test_requeue_respects_the_buffer_bound
    with_body_cap(10_000_000) { requeue_bound_check }
  end

  def requeue_bound_check
    dropped = []
    c, = make(big_batch_429, flush_interval: 30, backoff_base: 0.01, on_drop: ->(n, _t) { dropped << n })
    # 1,000 points in flight, the buffer then refills to its bound while they are away.
    c.instance_variable_set(:@stop, true) # no background sender: the test takes the batch itself
    1000.times { |i| c.value('b', i) }
    batch = c.instance_variable_get(:@lock).synchronize { c.__send__(:take_batch_locked) }
    assert_equal 1000, batch.n
    9_500.times { |i| c.value('b', 1000 + i) }
    c.__send__(:requeue_batch, batch)
    st = c.stats
    assert_equal 500, st[:dropped], 'the oldest points beyond the bound are dropped and counted'
    assert_equal 500, dropped.sum
    assert_equal 100, c.batch_points_cap
    assert_equal 10_000, c.instance_variable_get(:@buffer).size
  end
end
