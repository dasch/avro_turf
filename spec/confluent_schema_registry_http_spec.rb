# frozen_string_literal: true

require "webmock/rspec"
require "avro_turf/confluent_schema_registry"

describe AvroTurf::ConfluentSchemaRegistry, "over HTTP" do
  let(:server) { TCPServer.new("127.0.0.1", 0) }
  let(:url) { "http://127.0.0.1:#{server.addr[1]}" }
  let(:options) { {} }
  let(:registry) { described_class.new(url, logger: Logger.new(nil), **options) }
  let(:requests) { Queue.new }

  around do |example|
    WebMock.disable!
    example.run
  ensure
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
    expect { registry.register("person", "string") }.to raise_error(Excon::Error::Socket)
    expect(requests.size).to eq(1)
  end

  context "with a retry limit" do
    let(:options) { {retry_limit: 2} }

    it "counts the initial attempt and disables implicit client retries" do
      serve(:disconnect, :disconnect, 200)
      expect { registry.subjects }.to raise_error(Excon::Error::Socket)
      expect(requests.size).to eq(2)
    end
  end

  context "with a proxy and custom resolver" do
    let(:url) { "http://a+b:p%40ss@registry.example.com/ignored?default=yes" }
    let(:resolver) { double("resolver") }
    let(:options) do
      {proxy: "http://user:pass@proxy.example.com:#{server.addr[1]}", resolv_resolver: resolver,
       user: "ignored", path_prefix: "api", schema_context: "one two"}
    end

    it "resolves the proxy and sends the registry host, credentials and context" do
      expect(resolver).to receive(:each_address).with("proxy.example.com").and_yield("127.0.0.1")
      serve { {schema: "int"}.to_json }
      expect(registry.fetch(7)).to eq("int")
      headers = requests.pop.first
      expect(headers.lines.first).to eq("GET http://registry.example.com/api/schemas/ids/7?subject=%3A.one+two%3A HTTP/1.1\r\n")
      expect(headers).to include("Host: registry.example.com\r\n", "\r\nAuthorization: Basic YStiOnBAc3M=\r\n",
        "Proxy-Authorization: Basic dXNlcjpwYXNz\r\n", "Accept-Encoding: deflate, gzip\r\n")
    end
  end
end
