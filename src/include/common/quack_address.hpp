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
#include "duckdb/common/vector.hpp"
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
	//! The path a client puts in front of the paths of the server, e.g. `/duckdb`. A reverse proxy routes by it and
	//! removes it again: the server does not know it. Empty if the URI names none, and never with a trailing `/`.
	const string &Prefix() const {
		return prefix;
	}
	//! Whether the host is this machine: `localhost`, `127.0.0.1` or `::1`.
	bool IsLocal() const;
	//! The URL of the server without a path, e.g. `https://localhost:9494`: what it listens on, and what a client
	//! connects to.
	string HttpUrl(bool ssl) const;
	//! The HTTP path a client sends its requests to: `/quack` below the prefix, e.g. `/duckdb/quack`.
	string EndpointPath() const;
	//! The canonical spelling: `quack:host:port` in lower case, with an IPv6 host in brackets, followed by the
	//! prefix as it was written. This is the spelling that is shown, and the one a running server is registered
	//! under. A secret is looked up by the scopes that cover the address, see QuackScope.
	string ToString() const;

private:
	bool ipv6 = false;
	string host;
	uint16_t port = DEFAULT_PORT;
	string prefix;
};

//! The servers a quack secret applies to, as written in its SCOPE: every server (`quack:`), every port of one
//! host (`quack:host`), one server (`quack:host:port`) or one prefix of one server (`quack:host:port/prefix`). A
//! prefix belongs to one server, so a scope with a prefix but without a port is one of the default port.
class QuackScope {
public:
	//! The scope that covers every server.
	static constexpr const char *ALL_SERVERS = "quack:";

public:
	explicit QuackScope(const string &scope);
	//! The scopes that cover this address, from the most to the least specific: its prefix, its server (whatever the
	//! prefix), its host (whatever the port) and every server.
	static vector<QuackScope> Covering(const QuackAddress &address);

public:
	//! The address the scope leads to: none if it covers every server, the default port if it names no port.
	optional<QuackAddress> Address() const;
	//! The canonical spelling: `quack:`, `quack:host`, `quack:host:port` or `quack:host:port/prefix`, with the
	//! scheme and the host in lower case and an IPv6 host in brackets. This is the spelling a scope is stored in.
	const string &ToString() const;

private:
	string canonical;
};

} // namespace duckdb
