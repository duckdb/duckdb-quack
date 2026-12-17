//===----------------------------------------------------------------------===//
//
//
// common/quack_address.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include <cstdint>

namespace duckdb {

class QuackAddress {
public:
	//! The URI used if the user has not defined one.
	static constexpr const char *DEFAULT_URI = "quack:localhost";
	//! The port used if the user has not defined one in their URI.
	static constexpr uint16_t DEFAULT_PORT = 9494;

public:
	explicit QuackAddress(const string &uri);

	//! When QuackAddress is supplied with a `0` port the server will request any free port from the OS.
	//! So reconstruct with the assigned port.
	QuackAddress WithPort(uint16_t new_port) const;

	bool operator==(const QuackAddress &other) const;

public:
	const string &Host() const {
		return host;
	}
	uint16_t Port() const {
		return port;
	}
	bool IPv6() const {
		return ipv6;
	}
	//! Whether the host is this machine: `localhost`, `127.0.0.1` or `::1`.
	bool IsLocal() const;
	//! The URL the server listens on and the client sends its requests to, e.g. `https://localhost:9494`.
	string HttpUrl(bool ssl) const;
	//! The canonical spelling: `quack:host:port` in lower case, with an IPv6 host in brackets. This is the
	//! spelling that is shown, and the one a running server is registered under. A secret is looked up by the
	//! scopes that cover the address, see QuackScope.
	string ToString() const;

private:
	bool ipv6 = false;
	string host;
	uint16_t port = DEFAULT_PORT;
};

//! The servers a quack secret applies to, as written in its SCOPE: every server (`quack:`), every port of one
//! host (`quack:host`) or one server (`quack:host:port`).
class QuackScope {
public:
	//! The scope that covers every server.
	static constexpr const char *ALL_SERVERS = "quack:";

public:
	explicit QuackScope(const string &scope);
	//! The scope that covers the server at this address and no other.
	static QuackScope Server(const QuackAddress &address);
	//! The scope that covers every port of the host of this address.
	static QuackScope Host(const QuackAddress &address);

public:
	//! The server the scope leads to: none if it covers every server, the default port if it names no port.
	optional<QuackAddress> Address() const;
	//! The canonical spelling: `quack:`, `quack:host` or `quack:host:port` in lower case, with an IPv6 host in
	//! brackets. This is the spelling a scope is stored in.
	const string &ToString() const;

private:
	string canonical;
};

} // namespace duckdb
