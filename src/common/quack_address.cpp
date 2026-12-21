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

//! A port number: decimal digits only, with a value between 0 and 65535.
bool TryParsePort(const string &input, uint16_t &result) {
	uint32_t port = 0;
	for (auto c : input) {
		if (!StringUtil::CharacterIsDigit(c)) {
			return false;
		}
		// checked at every digit, so that the value cannot overflow however many digits there are
		port = port * 10 + static_cast<uint32_t>(c - '0');
		if (port > NumericLimits<uint16_t>::Maximum()) {
			return false;
		}
	}
	result = static_cast<uint16_t>(port);
	return !input.empty();
}

uint16_t ParsePort(const string &input) {
	uint16_t port;
	if (!TryParsePort(input, port)) {
		throw InvalidInputException("Invalid Port \"%s\" - must be a number between 0 and 65535", input);
	}
	return port;
}

//! A `quack:` URI taken apart.
struct ParsedUri {
	bool ipv6 = false;
	string host;
	//! Empty if the URI names no port.
	optional<uint16_t> port;
};

ParsedUri ParseUri(const string &uri_p) {
	auto uri = StringUtil::Lower(uri_p);
	StringUtil::Trim(uri);

	if (!(Take(uri, "quack://") || Take(uri, "quack:"))) {
		throw InvalidInputException("Invalid DuckDB Quack RPC URI, needs to start with 'quack:'");
	}

	ParsedUri result;
	result.ipv6 = Take(uri, "[");
	result.host = TakeUntil(uri, result.ipv6 ? ']' : ':');
	if (result.ipv6 && !Take(uri, "]")) {
		throw InvalidInputException("Invalid IPv6 URL, missing ']'");
	}
	if (result.host.empty()) {
		throw InvalidInputException("Missing hostname");
	}
	if (result.host.find_first_of("/?#@[] \t") != string::npos) {
		throw InvalidInputException("Invalid hostname \"%s\"", result.host);
	}

	if (Take(uri, ":")) {
		result.port = ParsePort(uri);
	} else if (!uri.empty()) {
		throw InvalidInputException("Invalid Quack URI \"%s\": unexpected \"%s\" after the host", uri_p, uri);
	}
	return result;
}

//! The host the way it is written in a URI.
string UriHost(bool ipv6, const string &host) {
	return ipv6 ? "[" + host + "]" : host;
}

} // namespace

QuackAddress::QuackAddress(const string &uri) {
	auto parsed = ParseUri(uri);
	ipv6 = parsed.ipv6;
	host = std::move(parsed.host);
	port = parsed.port.value_or(DEFAULT_PORT);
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
	return StringUtil::Format("http%s://%s:%d", ssl ? "s" : "", UriHost(ipv6, host), port);
}

string QuackAddress::ToString() const {
	return "quack:" + UriHost(ipv6, host) + ":" + std::to_string(port);
}

QuackScope::QuackScope(const string &scope_p) : canonical(ALL_SERVERS) {
	auto scope = StringUtil::Lower(scope_p);
	StringUtil::Trim(scope);
	if (scope.empty() || scope == "quack:" || scope == "quack://") {
		return;
	}
	auto parsed = ParseUri(scope_p);
	canonical += UriHost(parsed.ipv6, parsed.host);
	if (parsed.port) {
		canonical += ":" + std::to_string(*parsed.port);
	}
}

QuackScope QuackScope::Server(const QuackAddress &address) {
	return QuackScope(address.ToString());
}

QuackScope QuackScope::Host(const QuackAddress &address) {
	return QuackScope(ALL_SERVERS + UriHost(address.IPv6(), address.Host()));
}

optional<QuackAddress> QuackScope::Address() const {
	if (canonical == ALL_SERVERS) {
		return nullopt;
	}
	return QuackAddress(canonical);
}

const string &QuackScope::ToString() const {
	return canonical;
}

} // namespace duckdb
