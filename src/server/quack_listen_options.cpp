#include "server/quack_listen_options.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"

namespace duckdb {

namespace {

void ValidateToken(const string &token) {
	if (token.size() < 4) {
		throw InvalidInputException("Quack server token must be at least 4 characters long");
	}
}

} // namespace

QuackListenOptions::QuackListenOptions(QuackAddress address_p, string token_p, QuackServerTlsConfig tls_p,
                                       bool allow_other_hostname)
    : address(std::move(address_p)), token(std::move(token_p)), tls(std::move(tls_p)) {
	if (!address.IsLocal() && !allow_other_hostname) {
		throw InvalidInputException(
		    "Only localhost is allowed as a Quack RPC hostname by default, set allow_other_hostname=true to override. "
		    "We strongly recommend reverse-proxying the Quack RPC when making it publicly available.");
	}
	ValidateToken(token);
}

} // namespace duckdb
