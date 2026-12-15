# frozen_string_literal: true

require "cgi/escape"
require "ipaddr"
require "net/http"
require "openssl"
require "timeout"
require "zlib"

class AvroTurf::ConfluentSchemaRegistry
  class NotFound < Net::HTTPError; end

  class HTTPClient
    autoload :UnixProxyHTTP, "avro_turf/confluent_schema_registry/unix_proxy_http"

    RETRY_STATUSES = [408, 429, 500, 501, 502, 503, 504].freeze
    REQUESTS = {get: Net::HTTP::Get, post: Net::HTTP::Post, put: Net::HTTP::Put}.freeze

    def initialize(url, user:, password:, proxy:, resolv_resolver:, connect_timeout:, timeout:, retry_limit:, **tls)
      @uri = URI.parse(url)
      raise ArgumentError, "Expected an HTTP or HTTPS registry URL" unless @uri.is_a?(URI::HTTP) && @uri.host

      @user = @uri.user ? URI::DEFAULT_PARSER.unescape(@uri.user) : user
      @password = @uri.password ? URI::DEFAULT_PARSER.unescape(@uri.password) : password
      @proxy = parse_proxy(environment_proxy || proxy)
      @unix_path = @proxy[:path] if @proxy && @proxy[:scheme] == "unix"
      @resolver = resolv_resolver unless @unix_path
      @connect_timeout = connect_timeout
      @timeout = timeout
      @retry_limit = retry_limit || 4
      @tls = tls
    end

    def request(path, method:, query: nil, body: nil, expects: [200], idempotent: false)
      path = "/#{path}" unless path.start_with?("/")
      query = query ? query.map { |key, value| "#{key}=#{CGI.escape(value.to_s)}" }.join("&") : @uri.query
      path = "#{path}?#{query}" if query
      raise ArgumentError, "Invalid request path" if path.match?(/[\r\n\0]/)

      attempts = idempotent ? @retry_limit : 1
      loop do
        attempts -= 1
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + @timeout if @timeout
        previous_error = $!
        begin
          response = perform(REQUESTS.fetch(method), path, body, deadline)
        rescue Timeout::Error, IOError, SystemCallError, SocketError, OpenSSL::SSL::SSLError, Net::HTTPBadResponse, Net::HTTPExceptions => error
          # Net::HTTP reads the trailing CRLF in an ensure block. A failed
          # read can mask an external interrupt and turn it into a retry.
          cause = error.cause
          raise cause if cause && !cause.equal?(previous_error) && !cause.is_a?(StandardError)
          next if attempts.positive?

          remaining(deadline) if deadline && error.is_a?(Timeout::Error)
          raise
        end

        status = response.code.to_i
        return decode(response) if expects.include?(status)
        next if attempts.positive? && RETRY_STATUSES.include?(status)

        error = (status == 404) ? NotFound : Net::HTTPError
        raise error.new("#{status} #{response.message}", response)
      end
    end

    private

    def perform(request_class, path, body, deadline)
      host = (@uri.port == @uri.default_port) ? @uri.host : "#{@uri.host}:#{@uri.port}"
      request = request_class.new(path, "Host" => host, "Content-Type" => CONTENT_TYPE,
        "Accept-Encoding" => "deflate, gzip", "User-Agent" => "avro_turf/#{AvroTurf::VERSION}")
      if @user || @password
        request.basic_auth(URI::DEFAULT_PARSER.unescape(@user.to_s), URI::DEFAULT_PARSER.unescape(@password.to_s))
      end
      request["Proxy-Connection"] = "Keep-Alive" if @proxy && !@uri.is_a?(URI::HTTPS)

      # Never share a socket across attempts: an interrupted registration can
      # leave its response unread, including the ID of a different schema.
      response = connect(deadline) do |http|
        if deadline
          request_with_deadline(http, request, body, deadline)
        else
          http.request(request, body)
        end
      end
      # Older net-http versions ignore EOF inside a Content-Length body.
      if response.body && !response.chunked? && response.content_length && response.body.bytesize < response.content_length
        raise EOFError, "incomplete response body"
      end
      response
    end

    # Net::HTTP applies timeouts per wait. Reduce the next wait whenever
    # control returns to us, without asynchronously interrupting the caller.
    def request_with_deadline(http, request, body, deadline)
      http.read_timeout = http.write_timeout = remaining(deadline)
      http.request(request, body) do |response|
        http.read_timeout = remaining(deadline)
        bytes = "".b
        response.read_body do |part|
          bytes << part
          http.read_timeout = remaining(deadline)
        end
        response.body = bytes if response.body
        remaining(deadline)
      end
    end

    def remaining(deadline, limit = 60)
      seconds = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      raise Timeout::Error, "request timeout reached" unless seconds.positive?
      [seconds, limit].min
    end

    def connect(deadline)
      return connection(nil, deadline).start { |http| yield http } unless @resolver

      failure = nil
      @resolver.each_address(@proxy ? @proxy[:hostname] : @uri.hostname) do |address|
        http = connection(address.to_s, deadline)
        begin
          http.start
        rescue SystemCallError => e
          failure = e
          next
        end
        begin
          return yield http
        ensure
          http.finish
        end
      end
      raise failure || SocketError.new("No address for #{@uri.hostname}")
    end

    def connection(address, deadline)
      http = @unix_path ? UnixProxyHTTP.for_proxy(@uri, @unix_path) : tcp_connection(address)
      http.max_retries = 0
      http.open_timeout = @connect_timeout if @connect_timeout
      if deadline
        http.read_timeout = http.write_timeout = remaining(deadline)
        http.open_timeout = remaining(deadline, http.open_timeout)
      end
      http
    end

    def tcp_connection(address)
      http = Net::HTTP.new(@uri.hostname, @uri.port, nil)
      if @proxy
        http.proxy_address = address || @proxy[:hostname]
        http.proxy_port = @proxy[:port]
        if @proxy[:user] || @proxy[:password]
          http.proxy_user = URI.decode_www_form_component(@proxy[:user].to_s)
          http.proxy_pass = URI.decode_www_form_component(@proxy[:password].to_s)
        end
      elsif address
        http.ipaddr = address
      end
      configure_tls(http) if @uri.is_a?(URI::HTTPS)
      http
    end

    def configure_tls(http)
      http.use_ssl = true
      http.cert_store = OpenSSL::X509::Store.new
      http.cert_store.set_default_paths
      http.ca_file = @tls[:ssl_ca_file] if @tls[:ssl_ca_file]
      cert = @tls[:client_cert_data] || (@tls[:client_cert] && File.read(@tls[:client_cert]))
      return unless cert

      key = @tls[:client_key_data] || (@tls[:client_key] && File.read(@tls[:client_key]))
      return unless key

      http.cert = OpenSSL::X509::Certificate.new(cert)
      http.key = OpenSSL::PKey.read(key, @tls[:client_key_pass])
      chain = @tls[:client_chain_data] || (@tls[:client_chain] && File.read(@tls[:client_chain]))
      if chain && OpenSSL::X509::Certificate.respond_to?(:load)
        http.extra_chain_cert = OpenSSL::X509::Certificate.load(chain)
      elsif chain
        http.extra_chain_cert = chain.scan(/-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----/m).map do |pem|
          OpenSSL::X509::Certificate.new(pem)
        end
      end
    end

    def parse_proxy(proxy)
      return if !proxy || proxy == ""

      if proxy.is_a?(Hash)
        proxy = proxy.merge(hostname: proxy[:hostname] || proxy[:host])
      else
        uri = URI(proxy)
        proxy = {scheme: uri.scheme, path: uri.path, hostname: uri.hostname, port: uri.port, user: uri.user, password: uri.password}
      end

      if proxy[:scheme] == "unix"
        unless proxy[:hostname].to_s.empty? && proxy[:path].to_s.start_with?("/")
          raise ArgumentError, "A Unix proxy requires a socket path without a host"
        end
        warn "The request to the Unix socket proxy is sent in plain text, even for HTTPS registries" if $VERBOSE && @uri.is_a?(URI::HTTPS)
      elsif proxy[:hostname].to_s.empty?
        raise ArgumentError, "Missing proxy hostname"
      elsif $VERBOSE && proxy[:scheme] == "https"
        warn "HTTPS proxy URLs use a plain TCP connection to the proxy"
      end
      proxy
    end

    # Environment proxies override the configured proxy. NO_PROXY only
    # excludes environment proxies, leaving an explicit proxy in effect.
    def environment_proxy
      proxy = ENV["https_proxy"] || ENV["HTTPS_PROXY"] if @uri.is_a?(URI::HTTPS)
      proxy ||= ENV["http_proxy"] || ENV["HTTP_PROXY"]
      return unless proxy

      exclusions = ENV["no_proxy"] || ENV["NO_PROXY"]
      bypass = exclusions.to_s.scan(/(\[[^\]]+\]|[^,:\s]+)(?::(\d+))?/).any? do |host, port|
        next if port && port.to_i != @uri.port
        next true if host == "*"

        host = host.delete_prefix("*.").delete_prefix(".")
        @uri.host == host || @uri.host.end_with?(".#{host}") || IPAddr.new(host).include?(@uri.hostname)
      rescue IPAddr::Error
        false
      end
      proxy unless bypass
    end

    def decode(response)
      body = response.body.to_s
      return body if body.empty?

      case response["Content-Encoding"].to_s.split(",").last&.strip&.downcase
      when "gzip", "x-gzip"
        Zlib.gunzip(body)
      when "deflate"
        begin
          Zlib::Inflate.inflate(body)
        rescue Zlib::DataError
          Zlib::Inflate.new(-Zlib::MAX_WBITS).inflate(body)
        end
      else
        body
      end
    end
  end
end
