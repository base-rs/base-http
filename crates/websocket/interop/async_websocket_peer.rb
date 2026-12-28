#!/usr/bin/env ruby
# frozen_string_literal: true

# Released under the MIT License.
# Copyright, 2026, by Samuel Williams.

# Interoperability with async-websocket over Async::HTTP's HTTP/1, both ways,
# with the same cases as `websockets_peer.py`.
#
# As a client, of `examples/echo.rs`, unsplit at `/` and full duplex at
# `/duplex`:
#
#     ruby async_websocket_peer.rb client http://127.0.0.1:9101
#
# As a server for `examples/autobahn_client.rs`, which speaks Autobahn's
# fuzzingserver URLs and echoes every case's data messages through Base's
# client:
#
#     ruby async_websocket_peer.rb server http://127.0.0.1:9103
#
# Each case prints one line; the exit status is the number of failures.
# async-websocket offers permessage-deflate, which Base declines until WS
# step 3, so every case also checks that the connection runs uncompressed.

require "async"
require "async/http/endpoint"
require "async/http/server"
require "async/websocket/client"
require "async/websocket/adapters/http"
require "async/notification"
require "async/websocket/version"
require "protocol/websocket/version"

LIMIT = 16 * 1024 * 1024 # Base's default message size limit.

# Records the pongs and the close received, which protocol-websocket's
# connection otherwise ignores or raises.
class Recording < Async::WebSocket::Connection
	attr :pongs, :close_code

	def initialize(...)
		super
		@pongs = []
		@close_code = nil
	end

	def receive_pong(frame)
		@pongs << frame.unpack
	end

	def receive_close(frame)
		@close_code, _ = frame.unpack
		super
	end
end

def payload(size, seed = 0)
	block = (0...256).map { |index| (index + seed) & 0xFF }.pack("C*")
	(block * (size / 256 + 1)).byteslice(0, size)
end

def check(condition, message)
	raise message unless condition
end

def text_message(string) = Protocol::WebSocket::TextMessage.new(string)
def binary_message(bytes) = Protocol::WebSocket::BinaryMessage.new(bytes)

def echoes(connection, message)
	connection.write(message)
	connection.flush
	received = connection.read
	check(received, "closed instead of echoing #{message.buffer.bytesize} bytes")
	check(received.class == message.class, "echoed as #{received.class}")
	check(received.buffer.b == message.buffer.b, "echo of #{message.buffer.bytesize} bytes differs")
end

def frame(type, finished, data, connection)
	type.new(finished, mask: connection.mask).pack(data)
end

# Read until the connection closes, returning the code of the close received.
def closing(connection)
	while connection.read; end
	connection.close_code
rescue Protocol::WebSocket::ClosedError => error
	error.code
end

CASES = {
	text: lambda do |connection|
		echoes(connection, text_message("hello"))
		echoes(connection, text_message(""))
		echoes(connection, text_message("κόσμε, 🌍, ü, \u{10ffff} " * 1000))
	end,
	binary: lambda do |connection|
		[0, 1, 125, 126, 127, 1024, 1025, 65535, 65536, 65537, 1 << 20, 8 << 20].each do |size|
			echoes(connection, binary_message(payload(size, size)))
		end
	end,
	at_the_limit: lambda do |connection|
		echoes(connection, binary_message(payload(LIMIT, 3)))
	end,
	fragmented: lambda do |connection|
		parts = ["fra", "gm", "ented ", "κό", "σμε"]
		parts.each_with_index do |part, index|
			type = index.zero? ? Protocol::WebSocket::TextFrame : Protocol::WebSocket::ContinuationFrame
			connection.write_frame(frame(type, index == parts.size - 1, part.b, connection))
		end
		# A ping between fragments.
		connection.write_frame(frame(Protocol::WebSocket::BinaryFrame, false, payload(70_000, 1), connection))
		connection.send_ping("between")
		connection.write_frame(frame(Protocol::WebSocket::ContinuationFrame, true, payload(70_000, 2), connection))
		connection.flush
		check(connection.read.buffer == "fragmented κόσμε", "fragmented text differs")
		check(connection.read.buffer.b == payload(70_000, 1) + payload(70_000, 2), "fragmented binary differs")
		check(connection.pongs == ["between"], "pongs #{connection.pongs.inspect}")
	end,
	ping: lambda do |connection|
		["", "x", payload(125)].each { |data| connection.send_ping(data) }
		echoes(connection, text_message("after pings"))
		# Pings sent together may be answered by one pong, for the latest, as
		# RFC 6455 §5.5.3 permits, and Base's duplex run does.
		check(connection.pongs.any? && connection.pongs.last.b == payload(125).b, "pongs #{connection.pongs.size}")
	end,
	pipelined: lambda do |connection|
		messages = (0...1000).map { |index| binary_message(payload(index * 37 % 5000, index)) }
		messages.each { |message| connection.write(message) }
		connection.flush
		messages.each do |message|
			check(connection.read.buffer.b == message.buffer.b, "pipelined echo differs")
		end
	end,
	# 64 MiB each way while reading, at most 1 MiB ahead of the echoes. Not
	# unbounded, as `websockets_peer.py`'s is: io-stream flushes the output
	# before every read (`IO::Stream::Readable#fill_read_buffer`), under the
	# lock a blocked write holds, so this side cannot read while its writes
	# wait for Base to read, and Base, whose echoes it then stops reading,
	# stops reading too.
	both_ways: lambda do |connection|
		total, size, window = 64 << 20, 64 << 10, 16
		message = binary_message(payload(size, 9))
		count = total / size
		received = 0
		progressed = Async::Notification.new
		Async do |task|
			sending = task.async do
				count.times do |index|
					progressed.wait while index - received >= window
					connection.write(message)
					connection.flush
				end
			end
			while received < count
				echoed = connection.read
				check(echoed.buffer.b == message.buffer.b, "echo differs")
				received += 1
				progressed.signal
			end
			sending.wait
		end.wait
	end,
	closes_normally: lambda do |connection|
		echoes(connection, text_message("bye"))
		connection.send_close(1000, "done")
		code = closing(connection)
		check(code == 1000, "closed with #{code.inspect}")
	end,
	closes_with_an_application_code: lambda do |connection|
		connection.send_close(4000, "application")
		code = closing(connection)
		check([1000, 4000].include?(code), "closed with #{code.inspect}")
		puts "      (Base answered 4000 with #{code})"
	end,
	over_the_limit_is_1009: lambda do |connection|
		connection.write(binary_message(payload(LIMIT + 1)))
		connection.flush
		code = closing(connection)
		check(code == 1009, "closed with #{code.inspect}")
	end,
	invalid_text_is_1007: lambda do |connection|
		connection.write_frame(frame(Protocol::WebSocket::TextFrame, true, "valid, then \xff".b, connection))
		connection.flush
		code = closing(connection)
		check(code == 1007, "closed with #{code.inspect}")
	end,
}

def finish(connection)
	unless connection.closed?
		connection.send_close(1000, "")
		code = closing(connection)
		check(code, "Base sent no close")
	end
end

def report(name, error)
	if error
		puts "FAIL  #{name}: #{error.class}: #{error.message}"
	else
		puts "ok    #{name}"
	end
	$stdout.flush
end

def run_client(url)
	failures = 0
	Sync do
		["/", "/duplex"].each do |path|
			endpoint = Async::HTTP::Endpoint.parse(url + path)
			CASES.each do |name, run|
				error = nil
				begin
					Async::WebSocket::Client.connect(endpoint, handler: Recording) do |connection|
						run.call(connection)
						finish(connection)
					end
				rescue => caught
					error = caught
				end
				failures += 1 if error
				report("#{path} #{name}", error)
			end
			error = nil
			begin
				Async::WebSocket::Client.connect(endpoint, protocols: ["chat", "echo"], handler: Recording) do |connection|
					check(connection.protocol == "echo", "subprotocol #{connection.protocol.inspect}")
					echoes(connection, text_message("with a subprotocol"))
				end
			rescue => caught
				error = caught
			end
			failures += 1 if error
			report("#{path} subprotocol", error)
			error = nil
			begin
				Async do |task|
					64.times.map do |index|
						task.async do
							Async::WebSocket::Client.connect(endpoint, handler: Recording) do |connection|
								100.times { |round| echoes(connection, binary_message(payload(index * 13 + round, index))) }
							end
						end
					end.each(&:wait)
				end.wait
			rescue => caught
				error = caught
			end
			failures += 1 if error
			report("#{path} sixty-four connections", error)
		end
	end
	failures
end

def run_server(url)
	failures = 0
	names = CASES.keys
	endpoint = Async::HTTP::Endpoint.parse(url)
	Sync do |task|
		server = nil
		application = lambda do |request|
			path, query = request.path.split("?", 2)
			query = URI.decode_www_form(query || "").to_h
			check(request.headers["sec-websocket-extensions"].nil?, "Base offered extensions")
			Async::WebSocket::Adapters::HTTP.open(request, handler: Recording) do |connection|
				case path
				when "/getCaseCount"
					connection.write(text_message(names.size.to_s))
					connection.flush
					connection.close
				when "/runCase"
					name = names[query["case"].to_i - 1]
					error = nil
					begin
						CASES[name].call(connection)
						finish(connection)
					rescue => caught
						error = caught
					end
					failures += 1 if error
					report(name, error)
				when "/updateReports"
					connection.close
					server.stop
				end
			end or Protocol::HTTP::Response[404, {}, []]
		end
		server = task.async { Async::HTTP::Server.new(application, endpoint).run }
		$stderr.puts "listening on #{url}"
		server.wait
	end
	failures
end

mode, where = ARGV
puts "async-websocket #{Async::WebSocket::VERSION}, protocol-websocket #{Protocol::WebSocket::VERSION}, Ruby #{RUBY_VERSION}"
failures = mode == "client" ? run_client(where.chomp("/")) : run_server(where)
puts "#{failures} failed"
exit [failures, 100].min
