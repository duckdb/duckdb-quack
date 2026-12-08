//===----------------------------------------------------------------------===//
//
//
// client/quack_client_endpoint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/quack_address.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

class ClientContext;
class Identifier;
class Value;

struct QuackClientParameters {
	//! Takes the option if it is one of the fields below. A NULL counts as not passed.
	void ParseOption(const Identifier &name, const Value &value);

	optional<string> token;
	//! The name of the secret that supplies the token and the certificate pin.
	optional_ptr<const Value> secret;
	//! Unset means: decide by the address and the certificate pin.
	optional<bool> disable_ssl;
	optional<string> ssl_fingerprint;
};

//! Where and how a client connects: the address of the server, whether to use TLS, and the one server
//! certificate to trust if the client pins one.
class QuackClientEndpoint {
public:
	//! No encryption.
	static QuackClientEndpoint Plain(QuackAddress address);
	//! TLS, with the server certificate verified against the certificate authorities.
	static QuackClientEndpoint Tls(QuackAddress address);
	//! TLS, trusting only the server certificate with this SHA-256 fingerprint.
	static QuackClientEndpoint PinnedTls(QuackAddress address, const string &ssl_fingerprint);

	//! The endpoint to connect to and the token to connect with. What was passed wins; whatever was not passed
	//! comes from one secret: the one that was named, else the one scoped to the address. `address` is unset
	//! when no host was given (`ATTACH 'quack:'`); the default secret then decides where to connect.
	static QuackClientEndpoint Resolve(ClientContext &context, const optional<QuackAddress> &address,
	                                   const QuackClientParameters &parameters, string &token);

public:
	bool operator==(const QuackClientEndpoint &other) const {
		return address == other.address && ssl == other.ssl && ssl_fingerprint == other.ssl_fingerprint;
	}

	const QuackAddress &Address() const {
		return address;
	}
	bool Ssl() const {
		return ssl;
	}
	//! Normalized SHA-256 fingerprint of the one server certificate the client trusts; empty means regular
	//! certificate verification.
	const string &SslFingerprint() const {
		return ssl_fingerprint;
	}
	string HttpUrl() const {
		return address.HttpUrl(ssl);
	}

private:
	QuackClientEndpoint(QuackAddress address_p, bool ssl_p, string ssl_fingerprint_p);

private:
	QuackAddress address;
	bool ssl;
	string ssl_fingerprint;
};

} // namespace duckdb
