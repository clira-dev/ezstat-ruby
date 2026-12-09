# EzStat Ruby SDK - Simple stat tracking for your apps.

require 'json'
require 'net/http'
require 'time'
require 'uri'

module EzStat
  VERSION = '0.2.2'.freeze

  # Serialises the reset a client does when it finds itself in a forked child.
  FORK_LOCK = Mutex.new

  # Clients with batching on, closed at exit so their waiting points are sent.
  # Weak keys: a client that is no longer referenced can still be collected.
  @batch_clients = ObjectSpace::WeakMap.new
  @registry_lock = Mutex.new
  @exit_hook = false

  class << self
    # @api private
    def register_batch_client(client)
      @registry_lock.synchronize do
        # The client is its own value: before Ruby 2.7 a WeakMap refuses true/nil/numbers.
        @batch_clients[client] = client
        unless @exit_hook
          @exit_hook = true
          # at_exit hooks run last in, first out: a hook the application registered before
          # this client runs after this flush, and the points it records are refused. The
          # README says so.
          at_exit { EzStat.close_batch_clients }
        end
      end
    end

    # @api private
    def close_batch_clients
      clients = @registry_lock.synchronize { @batch_clients.keys }
      clients.each do |client|
        begin
          before = client.stats[:failed]
          client.close
          lost = client.stats[:failed] - before
          next unless lost > 0 && client.logger.nil?

          what = lost == 1 ? '1 point was' : "#{lost} points were"
          $stderr.puts("ezstat: #{what} not sent before the program ended")
        rescue StandardError
          nil
        end
      end
    end
  end

  class Client
    DEFAULT_BASE_URL = 'https://api.ezstat.dev/api/ez'.freeze
    USER_AGENT = "ezstat-ruby/#{VERSION}".freeze

    # Batching (see README, "Batching (optional)").
    MAX_BATCH_POINTS = 100
    MAX_BATCH_BYTES = 7168
    FLUSH_INTERVAL = 1.0
    MAX_BUFFER_POINTS = 10_000
    MAX_TRIES = 3
    CONNECT_RETRY_WAIT = 1.0
    MAX_RETRY_AFTER = 300
    KEEPALIVE_IDLE = 30
    # Single points (batching off) reuse connections: an idle one is closed after POINT_IDLE
    # seconds, before a server's own idle limit; at most POINT_MAX_IDLE idle ones are kept.
    POINT_IDLE = 15
    POINT_MAX_IDLE = 8
    # The background sender ends when nothing has been queued for this long: a client that
    # is built per call must not leave a thread behind. The next point starts it again.
    SENDER_IDLE_EXIT = 30
    MAX_ABS_NUMBER = 1e15
    MAX_ABS_INTEGER = 10**15
    MAX_STAT_NAME_LENGTH = 128

    BATCH_SUFFIX = ']}'.freeze
    # The whitespace the server's trim removes from both ends of a stat name (String#strip
    # differs: it removes "\0" and keeps U+00A0), so a name is judged as the server judges it.
    TRIM_RE = /\A[\t\n\v\f\r \u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff]+|[\t\n\v\f\r \u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff]+\z/
    STRIP_CHARS_RE = /[<>"'&]/
    VALID_NAME_RE = /\A[a-zA-Z0-9_\-. ]+\z/

    # Errors that mean the connection could not be opened, so no byte of the request was sent.
    CONNECT_ERRORS = ([Net::OpenTimeout, SocketError] +
      %w[ECONNREFUSED EHOSTUNREACH ENETUNREACH EADDRNOTAVAIL]
        .select { |name| Errno.const_defined?(name) }
        .map { |name| Errno.const_get(name) }).freeze

    Batch = Struct.new(:body, :n, :entries)

    # Create a new EzStat client.
    #
    # @param api_key [String] Your EzStat API key
    # @param timeout [Integer] Request timeout in seconds (default: 5)
    # @param batch [Boolean] Send points in batches from a background thread (default: false)
    # @param logger [#warn, nil] Receives one line per failed batch or refused point (default: none)
    # @param base_url [String] Where points are sent (default: the EzStat API)
    # @param keepalive [Boolean] Without batching, reuse connections (default: true); false opens
    #   a new connection for every point, as 0.2.1 did
    def initialize(api_key, timeout: 5, batch: false, logger: nil, base_url: DEFAULT_BASE_URL, keepalive: true)
      @api_key = api_key
      @timeout = timeout
      @base_url = base_url
      @keepalive = keepalive ? true : false
      @point_lock = Mutex.new
      @point_idle = []
      @point_pid = Process.pid
      @batch = batch ? true : false
      @logger = logger
      @stats_lock = Mutex.new
      @sent = 0
      @failed = 0
      @dropped = 0
      return unless @batch

      @closed = false
      @prefix = batch_prefix
      init_batch_state
      EzStat.register_batch_client(self)
    end

    # Increment a stat by a count (default: 1).
    #
    # @param stat [String] Stat name
    # @param count [Integer] Amount to increment (default: 1)
    # @return [Boolean] true on success, false on error; with batching on, true when the point is queued
    def count(stat, count = 1)
      return enqueue(stat, 'count', count) if @batch

      record(send(stat, count: count))
    end

    # Record a value for a stat.
    #
    # @param stat [String] Stat name
    # @param value [Numeric] Value to record
    # @return [Boolean] true on success, false on error; with batching on, true when the point is queued
    def value(stat, value)
      return enqueue(stat, 'value', value) if @batch

      record(send(stat, value: value))
    end

    # @api private: the printed form of a client never shows the key, the prefix or the
    # points waiting in it.
    def inspect
      format('#<%s timeout=%p batch=%p sent=%d failed=%d dropped=%d>',
             self.class, @timeout, @batch, @sent, @failed, @dropped)
    rescue StandardError
      "#<#{self.class}>"
    end

    # @api private
    attr_reader :logger

    # How many points were sent, failed and dropped by this client.
    #
    # @return [Hash] {sent:, failed:, dropped:}
    def stats
      ensure_owner if @batch
      @stats_lock.synchronize { { sent: @sent, failed: @failed, dropped: @dropped } }
    end

    # Send the points waiting now and return when they have been tried (batching only).
    # It spends at most `timeout` seconds (default: the client's timeout): it does not wait
    # for the send lock or for a Retry-After past that, and a batch it could not start stays
    # queued at the front. A request under way ends at its own timeout.
    def flush(timeout: nil)
      return nil unless @batch

      ensure_owner
      return nil if @send_lock.owned?

      deadline = monotonic + budget(timeout)
      return nil unless acquire_send_lock(deadline)

      begin
        limit = @lock.synchronize { @buffer.size }
        drain(deadline, limit, true)
      ensure
        @send_lock.unlock
      end
      nil
    end

    # Close the idle connections kept for single points (the client still works afterwards), and
    # with batching on send the points still waiting, then stop. After `timeout` seconds no new
    # request is started; a request under way may finish, and what is still waiting is counted
    # failed. Points recorded after close are refused. Safe to call more than once.
    def close
      close_point_connections
      return nil unless @batch

      ensure_owner
      return nil if @send_lock.owned?

      thread = nil
      @lock.synchronize do
        return nil if @closed

        @deadline = monotonic + budget(nil)
        @closed = true
        @closing = true
        thread = @thread
        @cond.broadcast
      end
      # A request the sender has under way may have no timeout of its own (a timeout of
      # 0): when the deadline passes with the send lock still taken, the connection is
      # closed so that request ends and Close keeps its budget.
      take_send_for_close
      begin
        drain(@deadline, nil)
        close_connection
      ensure
        @send_lock.unlock
      end
      @lock.synchronize do
        @stop = true
        @cond.broadcast
      end
      thread.join(budget(nil) + 1) if thread && thread != Thread.current
      nil
    end

    # Marshal.dump must work: what crosses a process is the settings and the counters, never
    # the locks, the sender thread, the open connection or the points still waiting.
    def marshal_dump
      { api_key: @api_key, timeout: @timeout, base_url: @base_url, logger: @logger,
        keepalive: @keepalive, sent: @sent, failed: @failed, dropped: @dropped }
    end

    def marshal_load(data)
      initialize(data[:api_key], timeout: data[:timeout], batch: false,
                 logger: data[:logger], base_url: data[:base_url],
                 keepalive: data.fetch(:keepalive, true))
      @sent = data[:sent].to_i
      @failed = data[:failed].to_i
      @dropped = data[:dropped].to_i
    end

    # dup and clone: the copy gets its own empty pool and its own locks, so close on the copy
    # never touches the original's connections.
    def initialize_copy(other)
      super
      @point_lock = Mutex.new
      @point_idle = []
      @point_pid = Process.pid
      @stats_lock = Mutex.new
    end

    # @api private: the stat-name tag strip, character for character the server's.
    def self.strip_html_tags(text)
      open = text.index('<')
      return text if open.nil?

      parts = []
      pos = 0
      while open
        close = text.index('>', open + 1)
        break if close.nil?

        parts << text[pos...open]
        pos = close + 1
        open = text.index('<', pos)
      end
      parts.join + text[pos..-1]
    end

    private

    # One point: a POST with the key and the point in the form-encoded body, never in the URL
    # (the StatHat-compatible /ez form that the JavaScript SDK uses). An HTTP 200 can still carry
    # a refusal, {"status":"error","msg":...}, so the body is read; the reason goes to the
    # logger (key redacted) and the call returns false.
    def send(stat, count: nil, value: nil)
      form = { 'ezkey' => @api_key.to_s, 'stat' => stat.to_s }
      form['count'] = count.to_s unless count.nil?
      form['value'] = value.to_s unless value.nil?

      uri = URI(single_url)
      request = Net::HTTP::Post.new(uri.request_uri)
      request['Accept'] = 'application/json'
      request['User-Agent'] = USER_AGENT
      request.set_form_data(form)

      response = @keepalive ? perform_kept(uri, request) : perform_once(uri, request)
      body = answer_body(response)
      code = response.code.to_i
      unless code >= 200 && code < 300
        log("ezstat: point not sent: HTTP #{code}#{answer_message(body)}")
        return false
      end
      if error_body?(body) || error_field?(body)
        log("ezstat: point not stored: HTTP #{code} with an error answer#{answer_message(body)}")
        return false
      end
      true
    rescue StandardError
      false
    end

    # keepalive: false: a new connection for this point only.
    def perform_once(uri, request)
      # The timeout is normalised as on the batch path: 0, a negative number or a non-number
      # means no request timeout (nil), never a Net::HTTP error that would drop the point.
      timeout = request_timeout
      Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == 'https',
                                              open_timeout: timeout, read_timeout: timeout) do |http|
        http.request(request)
      end
    end

    # The default: a connection from this client's idle ones, or a new one. It goes back to the
    # idle ones after the answer was read, unless the server said it will close it. A request
    # that fails once it was written (the connection lost, a timeout) is NOT sent again on another
    # connection: the server may already have stored the point and a retry could count it twice.
    # A connection that the server closed while idle (or that was idle for POINT_IDLE seconds)
    # is found before anything is written and replaced, which is not a retry.
    def perform_kept(uri, request)
      http = take_point_connection(uri)
      begin
        response = http.request(request)
      rescue StandardError
        finish_point_connection(http)
        raise
      end
      if wants_close?(response)
        finish_point_connection(http)
      else
        give_point_connection(http, uri)
      end
      response
    end

    def take_point_connection(uri)
      origin = [uri.scheme, uri.hostname, uri.port]
      timeout = request_timeout
      http = nil
      @point_lock.synchronize do
        reset_point_pool_after_fork
        while (entry = @point_idle.pop)
          candidate, entry_origin, used = entry
          if entry_origin == origin && candidate.started? && monotonic - used <= POINT_IDLE &&
             !server_closed?(candidate)
            http = candidate
            break
          end
          finish_point_connection(candidate)
        end
      end
      if http.nil?
        http = Net::HTTP.new(uri.hostname, uri.port)
        http.use_ssl = uri.scheme == 'https'
        http.max_retries = 0 if http.respond_to?(:max_retries=)
        # Net::HTTP's own default is 2 s: it would close an idle kept connection before POINT_IDLE.
        http.keep_alive_timeout = POINT_IDLE if http.respond_to?(:keep_alive_timeout=)
        apply_point_timeouts(http, timeout)
        http.start
      else
        apply_point_timeouts(http, timeout)
      end
      http
    end

    def apply_point_timeouts(http, timeout)
      http.open_timeout = timeout
      http.read_timeout = timeout
      http.write_timeout = timeout if http.respond_to?(:write_timeout=)
      socket = http.instance_variable_get(:@socket)
      socket.read_timeout = timeout if socket.respond_to?(:read_timeout=)
      socket.write_timeout = timeout if socket.respond_to?(:write_timeout=)
    rescue StandardError
      nil
    end

    def give_point_connection(http, uri)
      keep = false
      @point_lock.synchronize do
        reset_point_pool_after_fork
        if @point_idle.size < POINT_MAX_IDLE
          @point_idle << [http, [uri.scheme, uri.hostname, uri.port], monotonic]
          keep = true
        end
      end
      finish_point_connection(http) unless keep
    end

    def finish_point_connection(http)
      http.finish if http && http.started?
    rescue StandardError
      nil
    end

    # A forked child must not use, or close, the connections of its parent: it drops them.
    def reset_point_pool_after_fork
      return if @point_pid == Process.pid

      @point_pid = Process.pid
      @point_idle = []
    end

    def close_point_connections
      idle = @point_lock.synchronize do
        reset_point_pool_after_fork
        taken = @point_idle
        @point_idle = []
        taken
      end
      idle.each { |entry| finish_point_connection(entry[0]) }
      nil
    rescue StandardError
      nil
    end

    # Only the first 64 KiB of an answer are looked at, as in every SDK.
    def answer_body(response)
      response.body.to_s.byteslice(0, 65_536).to_s
    rescue StandardError
      ''
    end

    # The per-point endpoint. The default base URL is the batch endpoint (.../api/ez); a point
    # goes to .../ez, as in the JavaScript SDK; a trailing slash on it is ignored. Any other base
    # URL is used as given.
    def single_url
      @base_url.to_s.sub(%r{/api/ez/*\z}, '/ez')
    end

    # " (msg)" from an {"msg": ...} or {"error": ...} answer, with the key redacted and then cut
    # to 200 characters (in that order, so a key at the cut is never shown in part); "" if none.
    def answer_message(body)
      data = JSON.parse(body.to_s)
      return '' unless data.is_a?(Hash)

      text = data['msg'] || data['error']
      text.nil? ? '' : " (#{redact(text.to_s)[0, 200]})"
    rescue StandardError
      ''
    end

    # An "error" that is a non-empty string or true in a JSON answer: the /api/v1 error shape. Other
    # values (0, false, null, "", [], {}) are not an error; the same rule in every SDK.
    def error_field?(body)
      data = JSON.parse(body.to_s)
      error = data.is_a?(Hash) ? data['error'] : nil
      error == true || (error.is_a?(String) && !error.empty?)
    rescue StandardError
      false
    end

    # Counting never raises into the application: a frozen client or a signal trap must not
    # turn a tracking call into an error.
    def record(ok)
      @stats_lock.synchronize do
        if ok
          @sent += 1
        else
          @failed += 1
        end
      end
      ok
    rescue StandardError
      ok
    end

    def add_sent(n)
      @stats_lock.synchronize { @sent += n }
    rescue StandardError
      nil
    end

    def add_failed(n)
      @stats_lock.synchronize { @failed += n }
    rescue StandardError
      nil
    end

    def add_dropped(n)
      @stats_lock.synchronize { @dropped += n }
    rescue StandardError
      nil
    end

    # --- batching: state ---------------------------------------------------------------

    def batch_prefix
      '{"ezkey":' + JSON.generate(@api_key.to_s) + ',"data":['
    rescue StandardError
      raise ArgumentError, 'ezstat: the API key is not valid text'
    end

    def init_batch_state
      @owner_pid = Process.pid
      @lock = Mutex.new
      @cond = ConditionVariable.new
      @send_lock = Mutex.new
      @buffer = []
      @buffer_bytes = 0
      @thread = nil
      @sender_idle_exit = SENDER_IDLE_EXIT
      @closing = false
      @stop = false
      @deadline = nil
      @not_before = 0.0
      @http = nil
      @http_origin = nil
      @last_used = nil
      @rng = Random.new
    end

    # A forked child must never send the points it inherited from its parent: the parent
    # still owns them. The child starts over with an empty buffer, zero counters, new locks,
    # no thread and no connection (the parent's connection object is dropped, not closed).
    def ensure_owner
      return if @owner_pid == Process.pid

      FORK_LOCK.synchronize do
        next if @owner_pid == Process.pid

        @stats_lock = Mutex.new
        @sent = 0
        @failed = 0
        @dropped = 0
        init_batch_state
      end
    end

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    # How long flush() and close() may spend: the timeout when it is a positive number,
    # 5 seconds when it is 0 or less or not a number.
    def budget(timeout)
      value = timeout.nil? ? @timeout : timeout
      seconds = value.to_f
      return 5.0 unless seconds.finite? && seconds > 0

      seconds
    rescue StandardError
      5.0
    end

    # The timeout of one request, normalised once: nil means no timeout.
    def request_timeout
      seconds = @timeout.to_f
      return nil unless seconds.finite? && seconds > 0

      seconds
    rescue StandardError
      nil
    end

    # Takes the send lock without waiting past `deadline`: flush() must not hang behind the
    # background sender's retry wait.
    def acquire_send_lock(deadline)
      loop do
        return true if @send_lock.try_lock
        return false if monotonic >= deadline

        sleep 0.005
      end
    end

    # --- batching: queueing ------------------------------------------------------------

    def enqueue(stat, field, number)
      ensure_owner
      return refuse('the client is closed') if @closed

      # A Symbol name is sent as its text, as the per-point request does.
      stat = stat.to_s if stat.is_a?(Symbol)

      item = nil
      problem = point_problem(stat, number)
      if problem.nil?
        item = encode_item(stat, field, number)
        if item.nil?
          problem = 'stat name is not valid'
        elsif @prefix.bytesize + item.bytesize + BATCH_SUFFIX.bytesize > MAX_BATCH_BYTES
          problem = 'point too large'
        end
      end
      return refuse(problem) if problem

      dropped = 0
      queued = @lock.synchronize do
        if @closed
          false
        else
          while @buffer.size >= MAX_BUFFER_POINTS
            oldest = @buffer.shift
            @buffer_bytes -= oldest[1].bytesize
            dropped += 1
          end
          @buffer << [monotonic, item]
          @buffer_bytes += item.bytesize
          start_flusher_locked
          @cond.broadcast if @buffer.size == 1 || ready_locked?
          true
        end
      end
      add_dropped(dropped) if dropped > 0
      return refuse('the client is closed') unless queued

      true
    rescue StandardError
      # Queueing is best effort too: a frozen client or a trap context returns false
      # instead of raising into the application.
      false
    end

    def refuse(problem)
      add_failed(1)
      log("ezstat: point not queued: #{problem}")
      false
    end

    # The server stores a batch whole or not at all, so one point it would refuse would sink
    # the whole batch. Each point is checked here with the same rule the server applies.
    def point_problem(stat, number)
      return 'stat name is not valid' unless valid_stat_name?(stat)
      return 'number is not valid' unless valid_number?(number)

      nil
    end

    def valid_stat_name?(raw)
      return false unless raw.is_a?(String)
      return false if server_trim(raw).empty?

      cleaned = server_trim(Client.strip_html_tags(raw).gsub(STRIP_CHARS_RE, ''))
      return false if cleaned.empty? || cleaned.length > MAX_STAT_NAME_LENGTH

      VALID_NAME_RE.match?(cleaned)
    rescue StandardError
      false
    end

    def server_trim(text)
      text.gsub(TRIM_RE, '')
    end

    def valid_number?(number)
      return false unless number.is_a?(Numeric)
      return false if number.is_a?(Complex)
      return number.abs <= MAX_ABS_INTEGER if number.is_a?(Integer)

      as_float = number.to_f
      as_float.finite? && as_float.abs <= MAX_ABS_NUMBER
    rescue StandardError
      false
    end

    def encode_item(stat, field, number)
      digits = number.is_a?(Integer) ? number.to_s : number.to_f.to_s
      '{"stat":' + JSON.generate(stat) + ',"' + field + '":' + digits + '}'
    rescue StandardError
      nil
    end

    # If no thread can be started now, the points stay queued: the next point tries again,
    # and flush/close send them from the caller's thread.
    def start_flusher_locked
      return if @thread && @thread.alive?

      @thread = Thread.new { flusher_loop }
      @thread.report_on_exception = false if @thread.respond_to?(:report_on_exception=)
      @thread.name = 'ezstat-flusher' if @thread.respond_to?(:name=)
    rescue ThreadError
      @thread = nil
    end

    # True when the waiting points already fill one batch (100 points or 7 KiB of body).
    def ready_locked?
      n = @buffer.size
      return true if n >= MAX_BATCH_POINTS

      @prefix.bytesize + @buffer_bytes + (n - 1) + BATCH_SUFFIX.bytesize > MAX_BATCH_BYTES
    end

    def take_batch_locked
      return nil if @buffer.empty?

      items = []
      entries = []
      size = @prefix.bytesize + BATCH_SUFFIX.bytesize
      while (entry = @buffer.first) && items.size < MAX_BATCH_POINTS
        extra = entry[1].bytesize + (items.empty? ? 0 : 1)
        break if !items.empty? && size + extra > MAX_BATCH_BYTES

        items << entry[1]
        entries << entry
        size += extra
        @buffer.shift
        @buffer_bytes -= entry[1].bytesize
      end
      Batch.new(@prefix + items.join(',') + BATCH_SUFFIX, items.size, entries)
    end

    # Puts a batch back at the front of the buffer: nothing from it was sent.
    def restore_batch(batch)
      @lock.synchronize do
        batch.entries.reverse_each do |entry|
          @buffer.unshift(entry)
          @buffer_bytes += entry[1].bytesize
        end
      end
      nil
    end

    # --- batching: sending -------------------------------------------------------------

    def flusher_loop
      while wait_for_due_batch
        @send_lock.synchronize do
          batch = @lock.synchronize { @closing ? nil : take_batch_locked }
          deliver(batch, nil) if batch
        end
      end
    rescue StandardError => e
      log("ezstat: background sender stopped (#{e.class})")
    end

    # Waits until a batch is due: a full batch is waiting, or the oldest point is one
    # second old. Returns false when the client is closing (close sends the rest itself).
    def wait_for_due_batch
      @lock.synchronize do
        loop do
          return false if @closing || @stop

          if @buffer.empty?
            # Nothing queued: wait for the next point, and when none comes for
            # @sender_idle_exit seconds let this thread end. The next point starts a new one.
            @cond.wait(@lock, @sender_idle_exit)
            if @buffer.empty? && !@closing && !@stop
              @thread = nil # a new point must start a new sender
              return false
            end
          else
            return true if ready_locked?

            wait = @buffer.first[0] + FLUSH_INTERVAL - monotonic
            return true if wait <= 0

            @cond.wait(@lock, wait)
          end
        end
      end
    end

    # Sends waiting batches in order. With a limit, stops after that many points; with a
    # deadline (close), what is left when it passes is counted failed.
    def drain(deadline, limit, keep_unsent = false)
      loop do
        return if limit && limit <= 0

        batch = @lock.synchronize { take_batch_locked }
        return if batch.nil?

        limit -= batch.n if limit
        cutoff = effective_deadline(deadline)
        if cutoff && monotonic >= cutoff
          return restore_batch(batch) if keep_unsent

          left = @lock.synchronize do
            n = @buffer.size
            @buffer.clear
            @buffer_bytes = 0
            n
          end
          fail_points(batch.n + left, "ezstat: #{batch.n + left} points not sent: the client closed before they could be sent")
          return
        end
        return restore_batch(batch) if deliver(batch, deadline, keep_unsent) == :not_started
      end
    end

    def effective_deadline(deadline)
      deadline || (@closing ? @deadline : nil)
    end

    # One batch, tried at most MAX_TRIES times. Retried only when nothing from it was stored:
    # a 503 or 429 that carries Retry-After, or a connection that could not be opened.
    # Returns :sent, :failed, or :not_started when a flush budget ran out before anything
    # was sent (the caller then puts the batch back at the front).
    def deliver(batch, deadline, keep_unsent = false)
      tries = 0
      loop do
        if @not_before > monotonic && !wait_until(@not_before, deadline)
          return :not_started if keep_unsent && !@closing

          give_up(batch, 'the client closed before it could be sent again')
          return :failed
        end

        cutoff = effective_deadline(deadline)
        if cutoff && monotonic >= cutoff
          return :not_started if keep_unsent && !@closing

          give_up(batch, 'the client closed before it could be sent')
          return :failed
        end

        tries += 1
        # The close deadline bounds every request, whatever the client's timeout: a request
        # the sender starts while Close is under way cannot outlive Close's budget.
        outcome, detail, retry_after = post(batch.body, effective_deadline(deadline))
        case outcome
        when :accepted
          add_sent(batch.n)
          return :sent
        when :retry_after
          @not_before = monotonic + [retry_after, MAX_RETRY_AFTER].min + @rng.rand
          if tries >= MAX_TRIES
            give_up(batch, "#{detail} (#{tries} tries)")
            return :failed
          end
        when :connect_fail
          @not_before = monotonic + CONNECT_RETRY_WAIT + @rng.rand
          if tries >= MAX_TRIES
            give_up(batch, "could not connect (#{tries} tries)")
            return :failed
          end
        else
          give_up(batch, detail)
          return :failed
        end
      end
    rescue StandardError => e
      close_connection
      give_up(batch, "unexpected error (#{e.class}); not retried")
      :failed
    end

    def give_up(batch, reason)
      fail_points(batch.n, "ezstat: batch of #{batch.n} points not sent: #{reason}")
      nil
    end

    def fail_points(n, line)
      add_failed(n)
      log(line)
    end

    # Interruptible wait until the monotonic time `time`. False when a close budget forbids it.
    def wait_until(time, deadline)
      @lock.synchronize do
        loop do
          remaining = time - monotonic
          return true if remaining <= 0

          cutoff = effective_deadline(deadline)
          return false if cutoff && time > cutoff

          @cond.wait(@lock, remaining)
        end
      end
    end

    # Returns [:accepted], [:retry_after, detail, seconds], [:connect_fail, detail] or [:failed, detail].
    def post(body, request_deadline = nil)
      uri = URI(@base_url)
      begin
        open_connection(uri)
      rescue StandardError => e
        close_connection
        return [:connect_fail, "could not connect (#{e.class})"]
      end
      limit_request(request_deadline) if request_deadline
      request = Net::HTTP::Post.new(uri.request_uri)
      request['Content-Type'] = 'application/json'
      request['Accept'] = 'application/json'
      request['User-Agent'] = USER_AGENT
      request['X-EzStat-Strict'] = '1'
      request.body = body
      begin
        response = @http.request(request)
      rescue StandardError => e
        # The connection was already open, so the request was written: nothing here may be
        # retried as a connect failure, whatever the exception class says.
        close_connection
        return [:failed, error_detail(e)]
      end
      @last_used = monotonic
      close_connection if wants_close?(response)
      classify(response)
    end

    # One connection, kept open between batches. A new one is opened here, explicitly, so
    # any failure while opening it is known to have happened before the request was sent.
    def open_connection(uri)
      origin = [uri.scheme, uri.hostname, uri.port]
      if @http && (@http_origin != origin || !@http.started? || @last_used.nil? ||
                   monotonic - @last_used > KEEPALIVE_IDLE || server_closed?(@http))
        close_connection
      end
      unless @http.nil?
        timeout = request_timeout
        @http.open_timeout = timeout
        @http.read_timeout = timeout
        @http.write_timeout = timeout if @http.respond_to?(:write_timeout=)
        return
      end

      http = Net::HTTP.new(uri.hostname, uri.port)
      http.use_ssl = uri.scheme == 'https'
      timeout = request_timeout
      http.open_timeout = timeout
      http.read_timeout = timeout
      http.write_timeout = timeout if http.respond_to?(:write_timeout=)
      http.keep_alive_timeout = KEEPALIVE_IDLE
      http.max_retries = 0 if http.respond_to?(:max_retries=)
      http.start
      @http = http
      @http_origin = origin
      @last_used = monotonic
    end

    # An idle kept-alive connection that is readable has been closed by the server (or is
    # broken). Checked here so the new connection is opened by our own start, before any byte
    # of the request is sent. When the socket cannot be inspected, Net::HTTP's own check applies.
    def server_closed?(http)
      socket = http.instance_variable_get(:@socket)
      return false unless socket.respond_to?(:io)
      return true if socket.closed?

      !IO.select([socket.io.to_io], nil, nil, 0).nil?
    rescue StandardError
      true
    end

    # Cuts the request timeouts to what a flush budget has left, so flush() cannot outlive it.
    def limit_request(deadline)
      left = deadline - monotonic
      left = 0.001 if left <= 0
      http = @http
      return if http.nil?

      http.open_timeout = left
      http.read_timeout = left
      http.write_timeout = left if http.respond_to?(:write_timeout=)
      socket = http.instance_variable_get(:@socket)
      socket.read_timeout = left if socket.respond_to?(:read_timeout=)
      socket.write_timeout = left if socket.respond_to?(:write_timeout=)
    rescue StandardError
      nil
    end

    def close_connection
      http = @http
      @http = nil
      @http_origin = nil
      http.finish if http && http.started?
    rescue StandardError
      nil
    end

    # Close's own wait for the send lock. At the close deadline a request of the sender's
    # that is still under way is ended, whatever timeout it was started with.
    def take_send_for_close
      return if @send_lock.try_lock

      limit = Thread.new do
        sleep [@deadline - monotonic, 0].max
        abort_connection
      end
      begin
        @send_lock.lock
      ensure
        limit.kill
      end
    end

    # Ends a request that is under way without waiting for its own timeout. Used when the
    # close deadline passes while the sender holds the send lock: the batch it was sending
    # is counted failed by the sender, never sent again.
    def abort_connection
      http = @http
      socket = http.instance_variable_get(:@socket) if http
      io = socket.io if socket.respond_to?(:io)
      io.close if io && !io.closed?
    rescue StandardError
      nil
    end

    def connect_error?(error)
      CONNECT_ERRORS.any? { |klass| error.is_a?(klass) }
    end

    def error_detail(error)
      return 'timed out after sending; not retried' if error.is_a?(Timeout::Error)

      "failed after sending (#{error.class}); not retried"
    end

    def wants_close?(response)
      connection = response['connection'].to_s.downcase
      return true if connection.include?('close')

      response.http_version == '1.0' && !connection.include?('keep-alive')
    end

    def classify(response)
      code = response.code.to_i
      if code >= 200 && code < 300
        return [:failed, "HTTP #{code} with an error answer"] if error_body?(response.body)

        return [:accepted]
      end
      if code == 503 || code == 429
        seconds = parse_retry_after(response['retry-after'])
        return [:retry_after, "HTTP #{code}", seconds] if seconds
      end
      [:failed, "HTTP #{code}"]
    end

    def error_body?(body)
      data = JSON.parse(body.to_s)
      data.is_a?(Hash) && data['status'] == 'error'
    rescue StandardError
      false
    end

    # Retry-After as delta-seconds or an HTTP-date; nil when absent or unreadable.
    def parse_retry_after(header)
      return nil if header.nil?

      text = header.to_s.strip
      return text.to_i if /\A\d+\z/.match?(text)

      seconds = Time.httpdate(text) - Time.now
      seconds > 0 ? seconds : 0
    rescue ArgumentError
      nil
    end

    # --- logging -----------------------------------------------------------------------

    def log(line)
      return if @logger.nil?

      active = (Thread.current[:ezstat_logging] ||= {})
      return if active[object_id]

      begin
        active[object_id] = true
        @logger.warn(redact(line))
      rescue StandardError
        nil
      ensure
        active.delete(object_id)
      end
    end

    # Belt and braces: every line is built from counts, statuses and class names, and is
    # still scrubbed of the key before it leaves the client.
    def redact(text)
      out = text.to_s
      key = @api_key.to_s
      return out if key.empty?

      www = URI.encode_www_form_component(key)
      strict = key.b.gsub(/[^A-Za-z0-9\-._~]/n) { |c| format('%%%02X', c.ord) }.force_encoding(key.encoding)
      forms = [key, www, www.gsub('+', '%20'), strict]
      begin
        forms << JSON.generate(key)[1..-2]
      rescue StandardError
        nil
      end
      forms.uniq.each { |form| out = out.gsub(form, '[redacted]') unless form.empty? }
      out
    end
  end
end
