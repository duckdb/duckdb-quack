//===----------------------------------------------------------------------===//
//
//
// client/quack_pinned_transport.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "client/quack_client_endpoint.hpp"
#include "client/quack_transport.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace duckdb_httplib_openssl {
class Client;
} // namespace duckdb_httplib_openssl

namespace duckdb {

class DatabaseInstance;

//! Sends requests over HTTPS to a server of which it trusts exactly one certificate, the one whose SHA-256
//! fingerprint the endpoint pins (ssl_fingerprint), instead of the CA chain. Self-signed quack_serve
//! certificates never verify against a CA, so this is how a client authenticates such a server. Talks
//! httplib+OpenSSL directly: the httpfs transport has no pinning hook.
class QuackPinnedTransport : public QuackTransport {
public:
	//! How long opening a connection may take: the TCP connect and the TLS handshake. A request that waits
	//! shorter than this (see QuackTransportRequest::timeout_seconds) bounds it further.
	static constexpr idx_t CONNECT_TIMEOUT_SECONDS = 30;
	//! How long closing the connection may take to tell the server. It does not wait for the server to answer.
	static constexpr idx_t CLOSE_TIMEOUT_SECONDS = 2;

public:
	QuackPinnedTransport(DatabaseInstance &db, const QuackClientEndpoint &endpoint_p);
	~QuackPinnedTransport() override;

	string Post(const QuackTransportRequest &request) override;

private:
	//! Make the client wait this long for the server from here on, also on the connection it has open. A new
	//! connection is opened within CONNECT_TIMEOUT_SECONDS, or within this if it is shorter.
	void SetTimeout(idx_t seconds);

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	unique_ptr<duckdb_httplib_openssl::Client> https_client;
	//! What the client was last set to wait, see SetTimeout.
	optional_idx timeout_seconds;
};

} // namespace duckdb
