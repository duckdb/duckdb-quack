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
	QuackPinnedTransport(DatabaseInstance &db, const QuackClientEndpoint &endpoint_p);
	~QuackPinnedTransport() override;

	string Post(const QuackTransportRequest &request) override;

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	unique_ptr<duckdb_httplib_openssl::Client> https_client;
};

} // namespace duckdb
