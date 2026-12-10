#include "client/quack_client_endpoint.hpp"

#include "common/quack_tls.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/types/value.hpp"
#include "quack_secret.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// QuackClientParameters
//===--------------------------------------------------------------------===//
void QuackClientParameters::ParseOption(const Identifier &name, const Value &value) {
	if (value.IsNull()) {
		return;
	}
	if (name == "token") {
		token = value.GetValue<string>();
	} else if (name == "secret") {
		secret = &value;
	} else if (name == "disable_ssl") {
		disable_ssl = value.GetValue<bool>();
	} else if (name == "ssl_fingerprint") {
		ssl_fingerprint = value.GetValue<string>();
	}
}

//===--------------------------------------------------------------------===//
// QuackClientEndpoint
//===--------------------------------------------------------------------===//
QuackClientEndpoint::QuackClientEndpoint(QuackAddress address_p, bool ssl_p, string ssl_fingerprint_p,
                                         case_insensitive_map_t<string> extra_http_headers_p)
    : address(std::move(address_p)), ssl(ssl_p), ssl_fingerprint(std::move(ssl_fingerprint_p)),
      extra_http_headers(std::move(extra_http_headers_p)) {
}

QuackClientEndpoint QuackClientEndpoint::Plain(QuackAddress address,
                                               case_insensitive_map_t<string> extra_http_headers) {
	return QuackClientEndpoint(std::move(address), false, string(), std::move(extra_http_headers));
}

QuackClientEndpoint QuackClientEndpoint::Tls(QuackAddress address, case_insensitive_map_t<string> extra_http_headers) {
	return QuackClientEndpoint(std::move(address), true, string(), std::move(extra_http_headers));
}

QuackClientEndpoint QuackClientEndpoint::PinnedTls(QuackAddress address, const string &ssl_fingerprint,
                                                   case_insensitive_map_t<string> extra_http_headers) {
	return QuackClientEndpoint(std::move(address), true, QuackTls::NormalizeFingerprint(ssl_fingerprint),
	                           std::move(extra_http_headers));
}

namespace {

string ResolveToken(const QuackClientParameters &parameters, optional_ptr<const SecretEntry> secret) {
	if (parameters.token) {
		return *parameters.token;
	}
	if (secret) {
		return QuackSecret::GetToken(*secret);
	}
	throw InvalidInputException("Could not find a Quack authentication token");
}

//! Empty when no certificate is pinned.
string ResolveSslFingerprint(const QuackClientParameters &parameters, optional_ptr<const SecretEntry> secret) {
	string result;
	if (parameters.ssl_fingerprint) {
		result = *parameters.ssl_fingerprint;
	} else if (secret) {
		QuackSecret::TryGetSslFingerprint(*secret, result);
	}
	return result;
}

} // namespace

QuackClientEndpoint QuackClientEndpoint::Resolve(ClientContext &context, const optional<QuackAddress> &passed_address,
                                                 const QuackClientParameters &parameters, string &token) {
	if (parameters.token && parameters.secret) {
		throw InvalidInputException("Cannot specify both token and secret - the secret supplies the token");
	}
	// the one secret that supplies whatever was not passed, and the address to connect to if none was passed
	unique_ptr<SecretEntry> secret;
	auto address = QuackSecret::Resolve(context, passed_address, parameters.secret, secret);
	token = ResolveToken(parameters, secret.get());
	auto ssl_fingerprint = ResolveSslFingerprint(parameters, secret.get());
	// from the same secret as the token and the pin: the token of one secret must not travel with the headers
	// of another
	case_insensitive_map_t<string> extra_http_headers;
	if (secret) {
		extra_http_headers = QuackSecret::GetExtraHttpHeaders(*secret);
	}

	// A pin only makes sense over TLS, so it turns TLS on, wherever it came from.
	if (!ssl_fingerprint.empty()) {
		if (parameters.disable_ssl && *parameters.disable_ssl) {
			throw InvalidInputException("ssl_fingerprint pins the server's TLS certificate and cannot be combined "
			                            "with disable_ssl");
		}
		return PinnedTls(std::move(address), ssl_fingerprint, std::move(extra_http_headers));
	}
	// No encryption on localhost and TLS elsewhere, unless disable_ssl says otherwise.
	auto ssl = parameters.disable_ssl ? !*parameters.disable_ssl : !address.IsLocal();
	return ssl ? Tls(std::move(address), std::move(extra_http_headers))
	           : Plain(std::move(address), std::move(extra_http_headers));
}

} // namespace duckdb
