#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include <cstdint>

#include "common/quack_address.hpp"

namespace duckdb {

namespace {

//! Remove the prefix from the input, if the prefix matches.
bool Take(string &input, const string &prefix) {
	if (!StringUtil::StartsWith(input, prefix)) {
		return false;
	}
	input.erase(0, prefix.size());
	return true;
}

//! Removes and returns everything in front of `delimiter`, or the entire input if it has none.
string TakeUntil(string &input, char delimiter) {
	auto result = input.substr(0, input.find(delimiter));
	input.erase(0, result.size());
	return result;
}

//! Parses a port number: decimal digits only, between 0 and 65535.
uint16_t ParsePort(const string &input) {
	auto digits_only = !input.empty() && input.find_first_not_of("0123456789") == string::npos;
	if (digits_only && input.size() <= 5) {
		auto value = std::stoi(input);
		if (value <= NumericLimits<uint16_t>::Maximum()) {
			return static_cast<uint16_t>(value);
		}
	}
	throw InvalidInputException("Invalid Port \"%s\" - must be a number between 0 and 65535", input);
}

} // namespace

QuackAddress::QuackAddress(const string &uri_p) {
	auto uri = StringUtil::Lower(uri_p);
	StringUtil::Trim(uri);

	if (!(Take(uri, "quack://") || Take(uri, "quack:"))) {
		throw InvalidInputException("Invalid DuckDB Quack RPC URI, needs to start with 'quack:'");
	}

	ipv6 = Take(uri, "[");
	host = TakeUntil(uri, ipv6 ? ']' : ':');
	if (ipv6 && !Take(uri, "]")) {
		throw InvalidInputException("Invalid IPv6 URL, missing ']'");
	}
	if (host.empty()) {
		throw InvalidInputException("Missing hostname");
	}
	if (host.find_first_of("/?#@[] \t") != string::npos) {
		throw InvalidInputException("Invalid hostname \"%s\"", host);
	}

	if (Take(uri, ":")) {
		port = ParsePort(uri);
	} else if (!uri.empty()) {
		throw InvalidInputException("Invalid Quack URI \"%s\": unexpected \"%s\" after the host", uri_p, uri);
	}
}

bool QuackAddress::operator==(const QuackAddress &other) const {
	return ipv6 == other.ipv6 && host == other.host && port == other.port;
}

QuackAddress QuackAddress::WithPort(uint16_t new_port) const {
	auto result = *this;
	result.port = new_port;
	return result;
}

bool QuackAddress::IsLocal() const {
	return host == "localhost" || host == "127.0.0.1" || host == "::1";
}

string QuackAddress::HttpUrl(bool ssl) const {
	return StringUtil::Format("http%s://%s:%d", ssl ? "s" : "", ipv6 ? "[" + host + "]" : host, port);
}

string QuackAddress::ToString() const {
	return "quack:" + (ipv6 ? "[" + host + "]" : host) + ":" + std::to_string(port);
}

} // namespace duckdb
