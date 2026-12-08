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
QuackClientEndpoint::QuackClientEndpoint(QuackAddress address_p, bool ssl_p, string ssl_fingerprint_p)
    : address(std::move(address_p)), ssl(ssl_p), ssl_fingerprint(std::move(ssl_fingerprint_p)) {
}

QuackClientEndpoint QuackClientEndpoint::Plain(QuackAddress address) {
	return QuackClientEndpoint(std::move(address), false, string());
}

QuackClientEndpoint QuackClientEndpoint::Tls(QuackAddress address) {
	return QuackClientEndpoint(std::move(address), true, string());
}

QuackClientEndpoint QuackClientEndpoint::PinnedTls(QuackAddress address, const string &ssl_fingerprint) {
	return QuackClientEndpoint(std::move(address), true, QuackTls::NormalizeFingerprint(ssl_fingerprint));
}

namespace {

//! The one secret that supplies whatever was not passed: the one that was named, else the one scoped to the
//! address.
unique_ptr<SecretEntry> FindSecret(ClientContext &context, const optional<QuackAddress> &address,
                                   const QuackClientParameters &parameters) {
	if (parameters.token && parameters.secret) {
		throw InvalidInputException("Cannot specify both token and secret - the secret supplies the token");
	}
	// Looked up by the canonical form of the address, so that the match does not depend on how it was written.
	if (address) {
		return QuackSecret::Find(context, parameters.secret, address->ToString());
	}
	// Without a host we connect to the default address. With neither a host nor a token to go on, a lone secret
	// is the default one, and its scope then says where to connect.
	auto default_lookup = parameters.token ? QuackSecret::DefaultLookup::SCOPE_MATCH_ONLY
	                                       : QuackSecret::DefaultLookup::ALLOW_SINGLE_SECRET;
	return QuackSecret::Find(context, parameters.secret, QuackAddress(QuackAddress::DEFAULT_URI).ToString(),
	                         default_lookup);
}

//! The address that was passed, else the one the secret is scoped to, else the default.
QuackAddress ConnectAddress(const optional<QuackAddress> &address, optional_ptr<const SecretEntry> secret) {
	if (address) {
		return *address;
	}
	string endpoint;
	if (secret && QuackSecret::TryGetEndpoint(*secret, endpoint)) {
		return QuackAddress(endpoint);
	}
	return QuackAddress(QuackAddress::DEFAULT_URI);
}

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
	auto secret = FindSecret(context, passed_address, parameters);
	auto address = ConnectAddress(passed_address, secret.get());
	token = ResolveToken(parameters, secret.get());
	auto ssl_fingerprint = ResolveSslFingerprint(parameters, secret.get());

	// A pin only makes sense over TLS, so it turns TLS on, wherever it came from.
	if (!ssl_fingerprint.empty()) {
		if (parameters.disable_ssl && *parameters.disable_ssl) {
			throw InvalidInputException("ssl_fingerprint pins the server's TLS certificate and cannot be combined "
			                            "with disable_ssl");
		}
		return PinnedTls(std::move(address), ssl_fingerprint);
	}
	// No encryption on localhost and TLS elsewhere, unless disable_ssl says otherwise.
	auto ssl = parameters.disable_ssl ? !*parameters.disable_ssl : !address.IsLocal();
	return ssl ? Tls(std::move(address)) : Plain(std::move(address));
}

} // namespace duckdb
