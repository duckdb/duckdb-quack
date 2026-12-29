//===----------------------------------------------------------------------===//
//
//
// client/quack_client_endpoint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/quack_address.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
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
	//! The name of the secret that supplies the token, the certificate pin and the extra HTTP headers.
	optional_ptr<const Value> secret;
	//! Unset means: decide by the address and the certificate pin.
	optional<bool> disable_ssl;
	optional<string> ssl_fingerprint;
};

//! Where and how a client connects to a Quack server.
class QuackClientEndpoint {
public:
	//! No encryption.
	static QuackClientEndpoint Plain(QuackAddress address, case_insensitive_map_t<string> extra_http_headers);
	//! TLS, with the server certificate verified against the certificate authorities.
	static QuackClientEndpoint Tls(QuackAddress address, case_insensitive_map_t<string> extra_http_headers);
	//! TLS, trusting only the server certificate with this SHA-256 fingerprint.
	static QuackClientEndpoint PinnedTls(QuackAddress address, const string &ssl_fingerprint,
	                                     case_insensitive_map_t<string> extra_http_headers);

	//! The endpoint to connect to and the token to connect with. What was passed wins; whatever was not passed
	//! comes from one secret: the one that was named, else the one scoped to the address. The extra HTTP
	//! headers cannot be passed, so they always come from that secret. `address` is unset when no host was
	//! given (`ATTACH 'quack:'`); the default secret then decides where to connect, unless a token was passed:
	//! that goes to the default address.
	static QuackClientEndpoint Resolve(ClientContext &context, const optional<QuackAddress> &address,
	                                   const QuackClientParameters &parameters, string &token);

public:
	bool operator==(const QuackClientEndpoint &other) const {
		return address == other.address && ssl == other.ssl && ssl_fingerprint == other.ssl_fingerprint &&
		       extra_http_headers == other.extra_http_headers;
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
	//! Sent with every HTTP request to the server, e.g. for a proxy or gateway in front of it.
	const case_insensitive_map_t<string> &ExtraHttpHeaders() const {
		return extra_http_headers;
	}
	//! What a connection is opened to, e.g. `https://localhost:9494`.
	string HttpOrigin() const {
		return address.HttpOrigin(ssl);
	}
	//! The HTTP path the requests are sent to, e.g. `/duckdb/quack`.
	string Path() const {
		return address.EndpointPath();
	}
	//! The URL the requests are sent to, e.g. `https://localhost:9494/duckdb/quack`.
	string HttpEndpoint() const {
		return address.HttpEndpoint(ssl);
	}

private:
	QuackClientEndpoint(QuackAddress address_p, bool ssl_p, string ssl_fingerprint_p,
	                    case_insensitive_map_t<string> extra_http_headers_p);

private:
	QuackAddress address;
	bool ssl;
	string ssl_fingerprint;
	case_insensitive_map_t<string> extra_http_headers;
};

} // namespace duckdb
