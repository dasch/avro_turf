# frozen_string_literal: true

# Net::HTTP has no public socket factory. Only Unix proxies need to replace
# the TCP connection; Net::HTTP still handles the HTTP request and response.
class AvroTurf::ConfluentSchemaRegistry::HTTPClient::UnixProxyHTTP < Net::HTTP
  attr_writer :unix_path

  def self.for_proxy(uri, path)
    http = new(uri.hostname, uri.port, nil)
    http.unix_path = path
    # Excon uses the absolute URL for HTTP and only the path for HTTPS.
    http.proxy_address = path unless uri.is_a?(URI::HTTPS)
    http
  end

  private

  def connect
    socket = Addrinfo.unix(@unix_path).connect(timeout: open_timeout)
    @socket = Net::BufferedIO.new(socket, read_timeout: read_timeout, write_timeout: write_timeout)
  end
end
