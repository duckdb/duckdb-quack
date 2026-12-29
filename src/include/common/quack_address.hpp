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
	//! Where the server takes Quack messages, below the prefix of the address.
	static constexpr const char *QUACK_ROUTE = "/quack";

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
	//! The HTTP path everything the server offers is below, e.g. `/duckdb`: for a reverse proxy that routes by
	//! path. Empty if the URI names none, and never with a trailing `/`.
	const string &Prefix() const {
		return prefix;
	}
	//! Whether the host is this machine: `localhost`, `127.0.0.1` or `::1`.
	bool IsLocal() const;
	//! Whether both addresses lead to the same server, i.e. they differ in nothing but the prefix.
	bool SameServer(const QuackAddress &other) const;
	//! What a connection is opened to: scheme, host and port, e.g. `https://localhost:9494`.
	string HttpOrigin(bool ssl) const;
	//! The URL of the server, which everything it offers is below: the origin and the prefix, e.g.
	//! `https://localhost:9494/duckdb`.
	string HttpUrl(bool ssl) const;
	//! The HTTP path Quack messages are sent to, e.g. `/duckdb/quack`.
	string EndpointPath() const;
	//! The URL Quack messages are sent to, e.g. `https://localhost:9494/duckdb/quack`.
	string HttpEndpoint(bool ssl) const;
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
	//! The most specific scope that covers this address: this prefix of its server and no other prefix, or the
	//! server if the address has no prefix.
	static QuackScope Endpoint(const QuackAddress &address);
	//! The scope that covers the server at this address and no other, whatever the prefix.
	static QuackScope Server(const QuackAddress &address);
	//! The scope that covers every port of the host of this address.
	static QuackScope Host(const QuackAddress &address);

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
