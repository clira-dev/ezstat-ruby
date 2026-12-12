# 0.2.2: single points (batching off) reuse one connection by default. A tiny keep-alive TCP
# server on 127.0.0.1 counts connections; nothing leaves the machine.
require 'minitest/autorun'
require 'socket'
require 'logger'
require 'stringio'
require 'uri'
require_relative '../lib/ezstat'

class KeepAliveServer
  attr_reader :port, :connections, :seen

  # behaviour: nil, or a lambda(stat, n) returning :drop (read the request, close, no answer),
  # :close (answer with Connection: close), :hang (never answer) or nil (answer normally).
  def initialize(behaviour = nil)
    @behaviour = behaviour
    @server = TCPServer.new('127.0.0.1', 0)
    @port = @server.addr[1]
    @connections = 0
    @seen = []
    @socks = []
    @lock = Mutex.new
    @thread = Thread.new { accept_loop }
  end

  def stop
    @thread.kill
    drop_idle_connections
    @server.close
  end

  def drop_idle_connections
    @lock.synchronize { @socks.each { |s| s.close unless s.closed? }; @socks.clear }
  end

  private

  def accept_loop
    loop do
      sock = @server.accept
      @lock.synchronize { @connections += 1; @socks << sock }
      Thread.new(sock) { |s| serve(s) }
    end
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
      body = sock.read(headers['content-length'].to_i).to_s
      stat = URI.decode_www_form(body).to_h['stat']
      n = @lock.synchronize { @seen << stat; @seen.size }
      action = @behaviour&.call(stat, n)
      return sock.close if action == :drop
      return sleep(5) if action == :hang

      if action.is_a?(Array) && action[0] == :redirect
        sock.write("HTTP/1.1 307 Temporary Redirect\r\nLocation: #{action[1]}\r\nContent-Length: 0\r\n\r\n")
        next
      end

      payload = '{"status":"ok"}'
      conn = action == :close ? "Connection: close\r\n" : ''
      sock.write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: #{payload.bytesize}\r\n#{conn}\r\n#{payload}")
      return sock.close if action == :close
    end
  rescue IOError, SystemCallError
    nil
  end
end

class KeepAliveTest < Minitest::Test
  KEY = 'SECRETKEY-abc123'.freeze

  def setup
    @servers = []
    @clients = []
    @old_proxy = ENV.values_at('http_proxy', 'HTTP_PROXY', 'NO_PROXY', 'no_proxy')
    ENV.delete('http_proxy')
    ENV.delete('HTTP_PROXY')
    ENV['NO_PROXY'] = '127.0.0.1'
  end

  def teardown
    @clients.each(&:close)
    @servers.each(&:stop)
    ENV['http_proxy'], ENV['HTTP_PROXY'], ENV['NO_PROXY'], ENV['no_proxy'] = @old_proxy
    ENV.delete_if { |_, v| v.nil? }
  end

  def make(behaviour = nil, **opts)
    server = KeepAliveServer.new(behaviour)
    @servers << server
    opts[:timeout] = 3 unless opts.key?(:timeout)
    client = EzStat::Client.new(KEY, batch: false, base_url: "http://127.0.0.1:#{server.port}/api/ez", **opts)
    @clients << client
    [client, server]
  end

  def test_one_tcp_connection_for_many_sends
    c, server = make
    25.times { |i| assert c.count('signups'), "send #{i}" }
    assert_equal 1, server.connections
    assert_equal 25, server.seen.size
    assert_equal({ sent: 25, failed: 0, dropped: 0 }, c.stats)
  end

  def test_keepalive_false_opens_a_connection_per_send
    c, server = make(nil, keepalive: false)
    4.times { assert c.count('signups') }
    assert_equal 4, server.connections
  end

  def test_threads_share_a_small_pool
    c, server = make
    results = Array.new(6) { Thread.new { Array.new(6) { c.count('signups') } } }.flat_map(&:value)
    assert results.all?
    assert_equal 36, server.seen.size
    assert_operator server.connections, :<=, 6
  end

  def test_reconnects_after_the_server_closes_the_idle_connection
    c, server = make
    assert c.count('a')
    server.drop_idle_connections
    sleep 0.1
    assert c.count('b')
    assert_equal 2, server.connections
    assert_equal %w[a b], server.seen
  end

  def test_reconnects_when_the_server_answers_connection_close
    c, server = make(->(_stat, _n) { :close })
    3.times { assert c.count('x') }
    assert_equal 3, server.connections
  end

  def test_no_duplicate_when_the_connection_dies_after_the_request_was_read
    c, server = make(->(stat, _n) { stat == 'dies' ? :drop : nil })
    assert c.count('warm')
    refute c.count('dies')
    assert_equal 1, server.seen.count('dies'), 'the point reached the server once, no retry'
    assert c.count('after')
    assert_equal({ sent: 2, failed: 1, dropped: 0 }, c.stats)
  end

  def test_timeout_still_applies
    c, = make(->(stat, _n) { stat == 'slow' ? :hang : nil }, timeout: 0.4)
    assert c.count('fast')
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    refute c.count('slow')
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 3
  end

  def test_timeout_zero_negative_nil_junk_mean_no_timeout
    [0, -1, nil, 'abc', Float::NAN].each do |timeout|
      [true, false].each do |keepalive|
        c, server = make(nil, timeout: timeout, keepalive: keepalive)
        assert c.count('s'), "timeout=#{timeout.inspect} keepalive=#{keepalive}"
        assert_equal 1, server.seen.size
      end
    end
  end

  def test_redirect_is_still_refused
    target = KeepAliveServer.new
    @servers << target
    c, source = make(->(_s, _n) { [:redirect, "http://127.0.0.1:#{target.port}/ez"] })
    3.times { refute c.count('x') }
    assert_equal 3, source.seen.size
    assert_equal [], target.seen
    assert_equal({ sent: 0, failed: 3, dropped: 0 }, c.stats)
  end

  def test_close_closes_idle_connections_and_the_client_still_works
    c, server = make
    assert c.count('a')
    c.close
    assert c.count('b')
    assert_equal 2, server.connections
  end

  def test_marshal_keeps_the_option_and_drops_connections
    c, server = make(nil, keepalive: false)
    copy = Marshal.load(Marshal.dump(c))
    @clients << copy
    2.times { assert copy.count('m') }
    assert_equal 2, server.connections
  end

  def test_fork_child_does_not_use_the_parents_connection
    skip 'fork is not available' unless Process.respond_to?(:fork)
    c, server = make
    assert c.count('parent')
    pid = fork { exit(c.count('child') ? 0 : 1) }
    Process.wait(pid)
    assert_equal 0, $?.exitstatus
    assert_equal 2, server.connections, 'the child opened its own connection'
    assert c.count('parent2')
    assert_equal 2, server.connections, 'the parent kept its own'
  end

  # S1/S2/S4/S5
  def test_single_url_ignores_a_trailing_slash
    c = EzStat::Client.new(KEY, batch: false, batch: false)
    {
      'https://api.ezstat.dev/api/ez' => 'https://api.ezstat.dev/ez',
      'https://api.ezstat.dev/api/ez/' => 'https://api.ezstat.dev/ez',
      'https://h/v2/api/ez' => 'https://h/v2/ez',
      'https://h/custom/path' => 'https://h/custom/path',
      'https://h/api/ez?x=1' => 'https://h/api/ez?x=1',
      'https://h/API/EZ' => 'https://h/API/EZ'
    }.each do |base, want|
      c.instance_variable_set(:@base_url, base)
      assert_equal want, c.__send__(:single_url), base
    end
  end

  def test_one_error_answer_rule
    c = EzStat::Client.new(KEY, batch: false, batch: false)
    refused = ['{"status":"error"}', '{"error":"x"}', '{"error":"0"}', '{"error":true}']
    fine = ['{"status":"ok"}', '{"error":0}', '{"error":[]}', '{}', '{"error":false}', '{"error":""}',
            '{"error":null}', '{"Status":"error"}', '{"Error":"x"}', '[]', 'null', 'ok', '', '{"status":"error"']
    refused.each { |b| assert c.__send__(:error_body?, b) || c.__send__(:error_field?, b), b }
    fine.each { |b| refute c.__send__(:error_body?, b) || c.__send__(:error_field?, b), b }
  end

  def test_70kb_answer_with_the_error_last_is_not_an_error
    big = '{"pad":"' + ('x' * 70_000) + '","status":"error"}'
    c, = make(->(_s, _n) { nil })
    # the mock answers {"status":"ok"}; check the truncation helper directly
    response = Struct.new(:body).new(big)
    refute c.__send__(:error_body?, c.__send__(:answer_body, response))
  end

  def test_redact_covers_percent_20_and_strict_forms
    key = "k &=+/%\u00e9~*'x"
    c = EzStat::Client.new(key, batch: false, batch: false)
    www = URI.encode_www_form_component(key)
    # raw, form encoding (+), %20 form, strict percent form (every byte outside A-Za-z0-9-._~)
    forms = [key, www, www.gsub('+', '%20'), 'k%20%26%3D%2B%2F%25%C3%A9~%2A%27x']
    forms.each do |f|
      out = c.__send__(:redact, "a #{f} b")
      assert_equal 'a [redacted] b', out, f
    end
  end

  # S1 (CoS review of 0.2.2): an idle connection is kept for 15 s, not Net::HTTP's default 2 s.
  def test_idle_connection_is_reused_after_a_3_second_pause
    c, server = make
    assert c.count('a')
    sleep 3
    assert c.count('b')
    assert_equal 1, server.connections, 'the connection was reused after 3 s idle'
  end

  # S2: dup / clone get their own pool; close on the copy leaves the original's connection alone.
  def test_dup_and_clone_have_their_own_pool
    %i[dup clone].each do |how|
      c, server = make
      assert c.count('a')
      copy = c.__send__(how)
      copy.close
      assert c.count('b')
      assert_equal 1, server.connections, "#{how}: close on the copy closed the original's connection"
      assert copy.count('c')
      assert_equal 2, server.connections, "#{how}: the copy opened its own connection"
    end
  end

  # M1 audit: a client loaded with Marshal, then fork, is fork-safe like a new one.
  def test_marshal_loaded_client_then_fork_is_fork_safe
    skip 'fork is not available' unless Process.respond_to?(:fork)
    c, server = make
    copy = Marshal.load(Marshal.dump(c))
    assert copy.count('warm')
    pid = fork { exit(copy.count('child') ? 0 : 1) }
    Process.wait(pid)
    assert_equal 0, $?.exitstatus
    assert copy.count('parent')
    assert_equal 2, server.connections, 'parent and child shared a connection'
  end
end
