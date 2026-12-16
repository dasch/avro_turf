# frozen_string_literal: true

require "tmpdir"
require "webmock/rspec"
require "avro_turf/confluent_schema_registry"

describe AvroTurf::ConfluentSchemaRegistry, "over HTTP" do
  let(:server) { TCPServer.new("127.0.0.1", 0) }
  let(:url) { "http://127.0.0.1:#{server.addr[1]}" }
  let(:options) { {} }
  let(:registry) { described_class.new(url, logger: Logger.new(nil), **options) }
  let(:requests) { Queue.new }

  around do |example|
    proxies = ENV.select { |key, _| %w[http_proxy https_proxy no_proxy].include?(key.downcase) }
    proxies.each_key { |key| ENV.delete(key) }
    WebMock.disable!
    example.run
  ensure
    ENV.update(proxies)
    WebMock.enable!
    @worker&.kill&.join
    server.close
  end

  def serve(*statuses, &block)
    listener = server
    @worker = Thread.new do
      loop do
        socket = listener.accept
        begin
          headers = socket.gets("\r\n\r\n")
          body = socket.read(headers[/Content-Length: (\d+)/i, 1].to_i)
          requests << [headers, body]
          status = statuses.shift || 200
          next if status == :disconnect
          if status.respond_to?(:call)
            status.call(socket)
            next
          end

          response = block ? block.call(headers) : {id: 42}.to_json
          socket.write("HTTP/1.1 #{status} Test\r\nContent-Length: #{response.bytesize}\r\n\r\n#{response}")
        ensure
          socket.close
        end
      end
    end
  end

  it "never uses an interrupted registration's response for the next schema" do
    interrupt = Class.new(Exception) # rubocop:disable Lint/InheritException
    client = Thread.current
    serve do |headers|
      if headers.include?("/subjects/first/")
        client.raise(interrupt)
        {id: 1}.to_json
      else
        {id: 2}.to_json
      end
    end

    expect { registry.register("first", "int") }.to raise_error(interrupt)
    expect(registry.register("second", "string")).to eq(2)
  end

  it "tries idempotent POSTs four times by default, replaying the body" do
    serve(408, 429, 503, 200)
    expect(registry.check("person", "string")).to eq("id" => 42)
    expect(requests.size).to eq(4)
    expect(4.times.map { requests.pop.last }).to all(eq('{"schema":"string"}'))
  end

  it "does not replay registration after a lost response" do
    serve(:disconnect)
    expect { registry.register("person", "string") }.to raise_error(EOFError)
    expect(requests.size).to eq(1)
  end

  it "retries an incomplete response even if the bytes received form valid JSON" do
    serve(->(socket) { socket.write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"id\":1}") }, 200)
    expect(registry.check("person", "string")).to eq("id" => 42)
    expect(requests.size).to eq(2)
  end

  it "rejects unexpected successful statuses without retrying" do
    serve(201)
    expect { registry.subjects }.to raise_error(Net::HTTPError) do |error|
      expect(error.response.code).to eq("201")
      expect(error.response.body).to eq('{"id":42}')
    end
    expect(requests.size).to eq(1)
  end

  context "with a request timeout" do
    let(:options) { {timeout: 0.2, retry_limit: 2} }

    it "shares the budget across reads and starts a fresh one on retry" do
      slow = lambda do |socket|
        socket.write("HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n")
        ['{"id":', "1", "}"].each do |piece|
          break if socket.wait_readable(0.09)
          socket.write(piece)
        end
      end
      serve(slow, 200)
      expect(registry.check("person", "string")).to eq("id" => 42)
      expect(requests.size).to eq(2)
    end

    it "propagates an interrupt even if reading the chunk terminator times out" do
      interrupt = Class.new(Exception) # rubocop:disable Lint/InheritException
      client = Thread.current
      partial_chunk = lambda do |socket|
        socket.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\na\r\n[")
        sleep 0.05
        client.raise(interrupt)
        socket.wait_readable(1)
      end
      serve(partial_chunk, 200)
      expect { registry.subjects }.to raise_error(interrupt)
      expect(requests.size).to eq(1)
    end
  end

  context "with a Unix socket proxy" do
    around do |example|
      Dir.mktmpdir do |dir|
        @path = File.join(dir, "proxy.sock")
        example.run
      end
    end

    let(:server) { UNIXServer.new(@path) }
    let(:options) { {proxy: "unix://#{@path}"} }
    let(:url) { "http://registry.example.com:8081" }

    it "sends the absolute registry URL to the socket" do
      serve
      expect(registry.register("person", "string")).to eq(42)
      expect(requests.pop.first.lines.first).to eq("POST #{url}/subjects/person/versions HTTP/1.1\r\n")
    end

    context "with an HTTPS registry" do
      let(:url) { "https://registry.example.com:8081" }

      it "warns that the local hop is plain HTTP and sends only the path" do
        verbose = $VERBOSE
        $VERBOSE = true
        serve
        expect { registry }.to output(/plain text/).to_stderr
        expect(registry.register("person", "string")).to eq(42)
        expect(requests.pop.first.lines.first).to eq("POST /subjects/person/versions HTTP/1.1\r\n")
      ensure
        $VERBOSE = verbose
      end
    end
  end

  context "with a retry limit" do
    let(:options) { {retry_limit: 2} }

    it "counts the initial attempt and disables implicit client retries" do
      serve(:disconnect, :disconnect, 200)
      expect { registry.subjects }.to raise_error(EOFError)
      expect(requests.size).to eq(2)
    end
  end

  context "with proxy options supplied as a hash" do
    let(:options) { {proxy: {host: "127.0.0.1", port: server.addr[1], user: "a+b", password: "p%2Bss"}} }
    let(:url) { "http://registry.example.com" }

    it "preserves literal plus signs and decodes percent escapes in proxy credentials" do
      serve
      registry.register("person", "string")
      expect(requests.pop.first[/^Proxy-Authorization: Basic (\S+)/i, 1].unpack1("m0")).to eq("a+b:p+ss")
    end
  end

  context "with a proxy and custom resolver" do
    let(:url) { "http://a+b%2520:p%2540ss@registry.example.com/ignored?default=yes" }
    let(:resolver) { double("resolver") }
    let(:options) do
      {proxy: "http://a+b:p+ss%20%2B@proxy.example.com:#{server.addr[1]}", resolv_resolver: resolver,
       user: "ignored", path_prefix: "api", schema_context: "one two"}
    end

    it "resolves the proxy and sends the registry host, credentials and context" do
      expect(resolver).to receive(:each_address).with("proxy.example.com").and_yield("127.0.0.1")
      serve { {schema: "int"}.to_json }
      expect(registry.fetch(7)).to eq("int")
      headers = requests.pop.first
      expect(headers.lines.first).to eq("GET http://registry.example.com/api/schemas/ids/7?subject=%3A.one+two%3A HTTP/1.1\r\n")
      expect(headers[/^Authorization: Basic (\S+)/i, 1].unpack1("m0")).to eq("a+b%20:p%40ss")
      expect(headers[/^Proxy-Authorization: Basic (\S+)/i, 1].unpack1("m0")).to eq("a+b:p+ss +")
      expect(headers).to include("Host: registry.example.com\r\n", "Accept-Encoding: deflate, gzip\r\n")
    end
  end
end
