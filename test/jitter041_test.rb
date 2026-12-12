# 0.4.1 flush jitter: each timed flush waits the interval in use (10 s by default) x
# U(1 - j, 1 + j), j = flush_jitter (default 0.2), drawn again for every flush; 0 turns it off;
# size-triggered flushes never wait. The draw's source is injectable (EzStat.flush_wait's r, or
# the client's @flush_random). A small HTTP server on 127.0.0.1 answers 200 and records when each
# request came. Nothing leaves the machine.
require 'minitest/autorun'
require 'socket'
require 'json'
require_relative '../lib/ezstat'

class JitterStub
  def initialize
    @server = TCPServer.new('127.0.0.1', 0)
    @port = @server.addr[1]
    @requests = []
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

  def requests
    @lock.synchronize { @requests.dup }
  end

  def wait_for(n, limit = 5)
    stop_at = JitterStub.now + limit
    sleep 0.01 until requests.size >= n || JitterStub.now > stop_at
    requests.size
  end

  def self.now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  private

  def accept_loop
    loop { Thread.new(@server.accept) { |s| serve(s) } }
  rescue IOError, Errno::EBADF
    nil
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
      json = begin
        JSON.parse(raw)
      rescue JSON::ParserError
        nil
      end
      @lock.synchronize { @requests << { at: JitterStub.now, json: json, encoding: headers['content-encoding'] } }
      body = '{"status":200,"msg":"ok"}'
      sock.write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: #{body.bytesize}\r\n\r\n#{body}")
    end
  rescue IOError, SystemCallError
    nil
  ensure
    sock.close rescue nil
  end
end

class Jitter041Test < Minitest::Test
  KEY = 'ezk_test_9f3c2a+key/with=odd&chars'.freeze

  def setup
    @servers = []
    @clients = []
  end

  def teardown
    @clients.each { |c| c.close rescue nil }
    @servers.each(&:stop)
  end

  def make(**opts)
    server = JitterStub.new
    @servers << server
    opts[:timeout] = 3 unless opts.key?(:timeout)
    client = EzStat::Client.new(KEY, base_url: server.url, compress: false, **opts)
    @clients << client
    [client, server]
  end

  def wait_of(client)
    client.__send__(:flush_wait_locked)
  end

  def test_version_defaults_and_constants
    assert_equal '0.4.2', EzStat::VERSION
    assert_equal 'ezstat-ruby/0.4.2', EzStat::Client::USER_AGENT
    assert_equal 0.2, EzStat::Client::FLUSH_JITTER
    assert_equal 0.5, EzStat::Client::MAX_FLUSH_JITTER
    assert_equal 0.2, EzStat::Client.new(KEY).instance_variable_get(:@flush_jitter)
    assert_equal 0.0, EzStat::Client.new(KEY, flush_jitter: 0).instance_variable_get(:@flush_jitter)
    assert_equal 0.1, EzStat::Client.new(KEY, flush_jitter: 0.1).instance_variable_get(:@flush_jitter)
  end

  def test_option_is_clamped_and_bad_values_give_the_default
    assert_equal 0.5, EzStat.flush_jitter_option(0.9)
    assert_equal 0.5, EzStat.flush_jitter_option(0.5)
    assert_equal 0.0, EzStat.flush_jitter_option(-1)
    assert_equal 0.0, EzStat.flush_jitter_option(0)
    assert_equal 0.35, EzStat.flush_jitter_option(0.35)
    [nil, Float::NAN, Float::INFINITY, -Float::INFINITY, '0.3', true, false, [], Complex(1, 1)].each do |bad|
      assert_equal 0.2, EzStat.flush_jitter_option(bad), bad.inspect
    end
    assert_equal 0.5, EzStat::Client.new(KEY, flush_jitter: 2).instance_variable_get(:@flush_jitter)
    assert_equal 0.0, EzStat::Client.new(KEY, flush_jitter: -0.3).instance_variable_get(:@flush_jitter)
    assert_equal 0.2, EzStat::Client.new(KEY, flush_jitter: 'x').instance_variable_get(:@flush_jitter)
  end

  def test_range_within_0_8_and_1_2_of_the_interval
    assert_in_delta 8.0, EzStat.flush_wait(10.0, 0.2, 0.0), 1e-12
    assert_in_delta 10.0, EzStat.flush_wait(10.0, 0.2, 0.5), 1e-12
    top = EzStat.flush_wait(10.0, 0.2, 1 - 2.0**-53)
    assert top > 11.9999 && top <= 12.0, top.to_s
    # A source that strays outside [0, 1) cannot push the wait outside the band.
    assert_in_delta 8.0, EzStat.flush_wait(10.0, 0.2, -5), 1e-12
    assert_in_delta 12.0, EzStat.flush_wait(10.0, 0.2, 7), 1e-12
    assert_in_delta 10.0, EzStat.flush_wait(10.0, 0.2, Float::NAN), 1e-12
    # The clamp applies here too: 0.9 acts as 0.5.
    assert_in_delta 5.0, EzStat.flush_wait(10.0, 0.9, 0.0), 1e-12
    rng = Random.new(41)
    waits = Array.new(20_000) { EzStat.flush_wait(EzStat::Client::FLUSH_INTERVAL, EzStat::Client::FLUSH_JITTER, rng.rand) }
    assert_operator waits.min, :>=, 8.0
    assert_operator waits.max, :<=, 12.0
    # And the whole band is used, not just one corner of it.
    assert_operator waits.min, :<, 8.1
    assert_operator waits.max, :>, 11.9
  end

  def test_mean_is_near_the_interval
    [Random.new(7), Random.new].each do |rng|
      n = 20_000
      mean = Array.new(n) { EzStat.flush_wait(10.0, 0.2, rng.rand) }.sum / n
      # sd of U(8, 12) is 1.155 s; the sd of a 20,000-draw mean is 0.0082 s.
      assert_in_delta 10.0, mean, 0.1
    end
  end

  def test_zero_disables
    [0.0, 0.25, 0.5, 0.999].each { |r| assert_equal 10.0, EzStat.flush_wait(10.0, 0, r) }
    c, = make(flush_jitter: 0)
    c.instance_variable_set(:@flush_random, -> { 0.0 }) # 8 s with jitter on
    assert_equal EzStat::Client::FLUSH_INTERVAL, wait_of(c)
  end

  def test_wait_is_drawn_again_for_every_flush
    c, server = make
    seq = [0.0, 0.5, 0.75, 0.25]
    draws = []
    c.instance_variable_set(:@flush_random, lambda {
      r = seq[[draws.size, seq.size - 1].min]
      draws << r
      r
    })
    waits = []
    4.times do |i|
      assert c.count("d#{i}")
      w = c.instance_variable_get(:@lock).synchronize { wait_of(c) }
      waits << w
      assert_equal w, c.instance_variable_get(:@lock).synchronize { wait_of(c) }, 'stable until the batch is taken'
      c.flush
    end
    assert_equal [8.0, 10.0, 11.0, 9.0], waits.map { |w| w.round(9) }
    assert_equal 4, draws.size, 'one draw per flush'
    assert_equal 4, server.wait_for(4, 2)
  end

  def test_a_forked_child_draws_its_own_wait
    c, = make
    stub = -> { 0.0 }
    c.instance_variable_set(:@flush_random, stub)
    assert_in_delta 8.0, wait_of(c), 1e-12
    c.instance_variable_set(:@owner_pid, -1) # as a forked child sees it
    c.__send__(:ensure_owner)
    assert_nil c.instance_variable_get(:@next_wait)
    refute_same stub, c.instance_variable_get(:@flush_random)
    w = wait_of(c)
    assert w >= 8.0 && w <= 12.0, w.to_s
  end

  def test_clients_started_together_get_different_waits
    waits = Array.new(50) do
      c = EzStat::Client.new(KEY)
      @clients << c
      wait_of(c)
    end
    assert_operator waits.uniq.size, :>, 40
    waits.each { |w| assert w >= 8.0 && w <= 12.0, w.to_s }
  end

  def test_jitter_spreads_the_interval_in_use
    # The draw scales whatever interval the client resolved: fast mode (1 s) and an explicit one.
    fast_low, = make(fast: true)
    fast_low.instance_variable_set(:@flush_random, -> { 0.0 })
    assert_in_delta 0.8, wait_of(fast_low), 1e-12
    fast_mid, = make(fast: true)
    fast_mid.instance_variable_set(:@flush_random, -> { 0.5 })
    assert_in_delta 1.0, wait_of(fast_mid), 1e-12
    explicit_low, = make(flush_interval: 4)
    explicit_low.instance_variable_set(:@flush_random, -> { 0.0 })
    assert_in_delta 3.2, wait_of(explicit_low), 1e-12
    explicit_high, = make(flush_interval: 4, flush_jitter: 0.5)
    explicit_high.instance_variable_set(:@flush_random, -> { 1.0 })
    assert_in_delta 6.0, wait_of(explicit_high), 1e-12
  end

  def test_the_jittered_wait_is_not_clamped_to_thirty_seconds
    # The 30 s cap applies to the interval, not to the wait: a 30 s interval may wait up to 36 s.
    assert_equal 30.0, EzStat::Client::MAX_FLUSH_INTERVAL
    mid, = make(flush_interval: 60) # clamped to 30 s
    mid.instance_variable_set(:@flush_random, -> { 0.5 })
    assert_in_delta 30.0, wait_of(mid), 1e-12
    high, = make(flush_interval: 60)
    high.instance_variable_set(:@flush_random, -> { 1.0 })
    assert_in_delta 36.0, wait_of(high), 1e-12
  end

  def test_timed_flush_follows_the_drawn_wait
    early, server = make
    early.instance_variable_set(:@flush_random, -> { 0.0 }) # 8 s
    t0 = JitterStub.now
    early.count('early')
    assert_equal 1, server.wait_for(1, 12)
    took = server.requests[0][:at] - t0
    assert took >= 7.9 && took < 8.5, format('low draw flushed after %.3f s', took)

    late, server2 = make
    late.instance_variable_set(:@flush_random, -> { 0.99 }) # 11.96 s
    t1 = JitterStub.now
    late.count('late')
    sleep 11.0
    assert_equal 0, server2.requests.size, 'a high draw has not flushed at 11 s'
    assert_equal 1, server2.wait_for(1, 5)
    took = server2.requests[0][:at] - t1
    assert took >= 11.9 && took < 12.6, format('high draw flushed after %.3f s', took)
  end

  def test_size_flush_unchanged
    c, server = make(flush_jitter: 0.5)
    c.instance_variable_set(:@flush_random, -> { 0.999 }) # a ~15 s timed wait
    t0 = JitterStub.now
    EzStat::Client::MAX_BATCH_POINTS.times { |i| c.count("s#{i}") }
    assert_equal 1, server.wait_for(1, 2)
    assert_operator server.requests[0][:at] - t0, :<, 1.0
    n = server.requests[0][:json]['data'].size
    assert_operator n, :<=, EzStat::Client::MAX_BATCH_POINTS
    # Full by the point cap, or by the 64 KiB cap (counted with a conservative ikey allowance):
    # then points are left waiting behind the batch.
    left = c.instance_variable_get(:@buffer).size rescue nil
    assert(n == EzStat::Client::MAX_BATCH_POINTS || (left && left > 0), "#{n} points, #{left.inspect} left")
  end
end
