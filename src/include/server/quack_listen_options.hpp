//===----------------------------------------------------------------------===//
//
//
// server/quack_listen_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/quack_address.hpp"
#include "server/quack_server_tls.hpp"

namespace duckdb {

//! This object always provides a valid and complete configuration for a Quack server.
class QuackListenOptions {
public:
	QuackListenOptions(QuackAddress address_p, string token_p, QuackServerTlsConfig tls_p,
	                   bool allow_other_hostname = false);

public:
	const QuackAddress &Address() const {
		return address;
	}
	const string &Token() const {
		return token;
	}
	const QuackServerTlsConfig &Tls() const {
		return tls;
	}

private:
	QuackAddress address;
	string token;
	QuackServerTlsConfig tls;
};

} // namespace duckdb
