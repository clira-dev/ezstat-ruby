# Unit tests for the unbatched send: POST, key in the body and never in the URL, and an HTTP 200
# with an error body is a failure. A tiny local TCP server only; nothing leaves the machine.
require 'minitest/autorun'
require 'socket'
require 'logger'
require 'stringio'
require 'uri'
require_relative '../lib/ezstat'

class MockServer
  attr_reader :seen, :port

  def initialize(status, body)
    @status = status
    @body = body
    @seen = []
    @server = TCPServer.new('127.0.0.1', 0)
    @port = @server.addr[1]
    @thread = Thread.new { serve }
  end

  def stop
    @thread.kill
    @server.close
  end

  private

  def serve
    loop do
      sock = @server.accept
      request_line = sock.gets.to_s
      headers = {}
      while (line = sock.gets) && line != "\r\n"
        name, value = line.split(':', 2)
        headers[name.downcase] = value.to_s.strip
      end
      body = sock.read(headers['content-length'].to_i).to_s
      method, target, = request_line.split(' ')
      @seen << { method: method, target: target, content_type: headers['content-type'], body: body }
      reason = @status == 200 ? 'OK' : 'Error'
      sock.write("HTTP/1.1 #{@status} #{reason}\r\nContent-Type: application/json\r\n" \
                 "Content-Length: #{@body.bytesize}\r\nConnection: close\r\n\r\n#{@body}")
      sock.close
    end
  rescue IOError, Errno::EBADF
    nil
  end
end

class PostHardeningTest < Minitest::Test
  KEY = 'SECRETKEY-abc123'.freeze

  def setup
    @servers = []
  end

  def teardown
    @servers.each(&:stop)
  end

  def client(status, body, **opts)
    server = MockServer.new(status, body)
    @servers << server
    [EzStat::Client.new(KEY, batch: false, timeout: 3, base_url: "http://127.0.0.1:#{server.port}/api/ez", **opts), server]
  end

  def test_count_is_post_with_key_in_body_not_url
    c, server = client(200, '{"status":"ok"}')
    assert c.count('signups', 3)
    seen = server.seen.first
    assert_equal 'POST', seen[:method]
    assert_equal '/ez', seen[:target]
    refute_includes seen[:target], KEY
    refute_includes seen[:target], '?'
    assert_match(%r{\Aapplication/x-www-form-urlencoded}, seen[:content_type])
    form = URI.decode_www_form(seen[:body]).to_h
    assert_equal KEY, form['ezkey']
    assert_equal 'signups', form['stat']
    assert_equal '3', form['count']
    assert_equal 1, c.stats[:sent]
  end

  def test_value_is_post_with_value_in_body
    c, server = client(200, '{"status":"ok"}')
    assert c.value('latency', 42.5)
    seen = server.seen.first
    assert_equal 'POST', seen[:method]
    refute_includes seen[:target], '?'
    assert_equal '42.5', URI.decode_www_form(seen[:body]).to_h['value']
  end

  def test_http_200_with_status_error_is_a_failure_and_logged_without_the_key
    io = StringIO.new
    c, = client(200, %({"status":"error","msg":"datapoint limit reached for #{KEY}"}), logger: Logger.new(io))
    refute c.count('signups')
    assert_equal 1, c.stats[:failed]
    assert_equal 0, c.stats[:sent]
    assert_includes io.string, 'datapoint limit reached'
    refute_includes io.string, KEY
  end

  def test_http_200_with_error_field_is_a_failure
    io = StringIO.new
    c, = client(200, '{"error":"invalid api key"}', logger: Logger.new(io))
    refute c.count('signups')
    assert_includes io.string, 'invalid api key'
  end

  def test_http_4xx_is_a_failure
    c, = client(429, '{"status":"error","msg":"quota"}')
    refute c.count('signups')
  end

  def test_non_json_200_is_success
    c, = client(200, 'ok')
    assert c.count('signups')
  end

  def test_version
    assert_equal '0.4.1', EzStat::VERSION
  end

  # 0.2.1 passed the raw timeout to Net::HTTP: 0 sent the POST and still returned false,
  # a negative number sent nothing. 0, negative, nil and a non-number mean no request timeout.
  def test_timeout_zero_negative_nil_and_junk_do_not_fail_the_send
    [0, -1, 0.0, nil, 'abc', Float::NAN].each do |timeout|
      server = MockServer.new(200, '{"status":"ok"}')
      @servers << server
      c = EzStat::Client.new(KEY, batch: false, timeout: timeout, base_url: "http://127.0.0.1:#{server.port}/api/ez")
      assert c.count('signups'), "timeout=#{timeout.inspect}: the call returned false"
      assert_equal 1, server.seen.size, "timeout=#{timeout.inspect}"
      assert_equal 'POST', server.seen.first[:method]
      assert_equal({ sent: 1, failed: 0, dropped: 0 }, c.stats.slice(:sent, :failed, :dropped))
    end
  end

  def test_positive_timeout_still_applies_to_the_send
    c = EzStat::Client.new(KEY, batch: false, timeout: 0.3, base_url: 'http://127.0.0.1:1/api/ez')
    refute c.count('signups')
    silent = TCPServer.new('127.0.0.1', 0) # accepts the connection, never answers
    begin
      c = EzStat::Client.new(KEY, batch: false, timeout: 0.3, base_url: "http://127.0.0.1:#{silent.addr[1]}/api/ez")
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      refute c.count('signups')
      assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 3
    ensure
      silent.close
    end
  end

  # The key is redacted before the message is cut to 200 characters, so a key that straddles
  # the cut is never shown in part.
  def test_key_at_the_200_character_cut_is_not_shown_in_part
    [180, 188, 192, 196, 199, 200].each do |pad|
      io = StringIO.new
      msg = ('x' * pad) + KEY + ' tail'
      c, = client(200, %({"status":"error","msg":"#{msg}"}), logger: Logger.new(io))
      refute c.count('signups')
      (4..KEY.length).each do |n|
        KEY.each_char.each_cons(n).map(&:join).uniq.each do |piece|
          refute_includes io.string, piece, "pad=#{pad}: part of the key (#{n} chars) was logged"
        end
      end
      assert_includes io.string, 'xxxx'
    end
  end
end

# A server that answers every request with a redirect to another local port.
class RedirectServer
  attr_reader :port, :seen

  def initialize(code, location)
    @code = code
    @location = location
    @seen = []
    @server = TCPServer.new('127.0.0.1', 0)
    @port = @server.addr[1]
    @thread = Thread.new { serve }
  end

  def stop
    @thread.kill
    @server.close
  end

  private

  def serve
    loop do
      sock = @server.accept
      request_line = sock.gets.to_s
      headers = {}
      while (line = sock.gets) && line != "\r\n"
        name, value = line.split(':', 2)
        headers[name.downcase] = value.to_s.strip
      end
      body = sock.read(headers['content-length'].to_i).to_s
      method, target, = request_line.split(' ')
      @seen << { method: method, target: target, body: body }
      sock.write("HTTP/1.1 #{@code} Redirect\r\nLocation: #{@location}\r\n" \
                 "Content-Length: 0\r\nConnection: close\r\n\r\n")
      sock.close
    end
  rescue IOError, Errno::EBADF
    nil
  end
end

class RedirectTest < Minitest::Test
  KEY = 'SECRETKEY-abc123'.freeze

  def setup
    @servers = []
  end

  def teardown
    @servers.each(&:stop)
  end

  # /ez answers 301, 302, 307 or 308 pointing at another local port. The key-bearing body must
  # never reach the redirect target, and the call must return failure.
  def test_redirects_are_not_followed_and_are_failures
    [301, 302, 307, 308].each do |code|
      target = MockServer.new(200, '{"status":"ok"}')
      source = RedirectServer.new(code, "http://127.0.0.1:#{target.port}/ez")
      @servers << target << source
      client = EzStat::Client.new(KEY, batch: false, timeout: 3, base_url: "http://127.0.0.1:#{source.port}/api/ez")
      result = client.count('signups')
      assert_equal 1, source.seen.length, "#{code}: the point was sent to /ez once"
      assert_equal 'POST', source.seen.first[:method], "#{code}: method"
      assert_empty target.seen, "#{code}: nothing was sent to the redirect target"
      refute result, "#{code}: a redirect is a failure"
      assert_equal 1, client.stats[:failed], "#{code}: failed counted"
      assert_equal 0, client.stats[:sent], "#{code}: sent not counted"
    end
  end
end
