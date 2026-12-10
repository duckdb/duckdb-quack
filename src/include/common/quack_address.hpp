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
	//!
	bool IsLocal() const;
	//!
	string HttpUrl(bool ssl) const;
	//!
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

public:
	//! The server the scope leads to: none if it covers every server, the default port if it names no port.
	optional<QuackAddress> Address() const;
	//! The canonical spelling: what QuackAddress::ToString() starts with for the servers the scope covers.
	const string &ToString() const;

private:
	string canonical;
};

} // namespace duckdb
