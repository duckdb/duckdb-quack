//===----------------------------------------------------------------------===//
//
//
// common/quack_address.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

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
	explicit QuackAddress(const string &uri_p);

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

} // namespace duckdb
