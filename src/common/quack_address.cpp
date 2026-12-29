#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include <algorithm>
#include <cstdint>

#include "common/quack_address.hpp"

namespace duckdb {

namespace {

//! Remove the prefix from the input, if the prefix matches. The case does not matter.
bool Take(string &input, const string &prefix) {
	if (!StringUtil::CIEquals(input.substr(0, prefix.size()), prefix)) {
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

//! The characters that are never encoded in a URI (RFC 3986, "unreserved").
bool IsUnreserved(char c) {
	return StringUtil::CharacterIsAlphaNumeric(c) || c == '-' || c == '.' || c == '_' || c == '~';
}

//! A path: segments of unreserved characters, each led by a `/`, and optionally a trailing `/`. Anything else
//! could be encoded, decoded or resolved on the way to the server (by the HTTP client, a proxy or the server
//! itself), and would then no longer be the path that was written.
bool IsValidPath(const string &path) {
	D_ASSERT(StringUtil::StartsWith(path, "/"));
	if (!std::all_of(path.begin(), path.end(), [](char c) { return c == '/' || IsUnreserved(c); })) {
		return false;
	}
	// no segment that is empty, `.` or `..`; the `/` that is added closes the last segment
	auto segments = path + "/";
	return !StringUtil::Contains(path, "//") && !StringUtil::Contains(segments, "/./") &&
	       !StringUtil::Contains(segments, "/../");
}

//! A `quack:` URI taken apart.
struct ParsedUri {
	bool ipv6 = false;
	string host;
	//! Empty if the URI names no port.
	optional<uint16_t> port;
	//! The path without a trailing `/`. Empty if the URI names none.
	string prefix;
};

ParsedUri ParseUri(const string &uri_p) {
	auto uri = uri_p;
	StringUtil::Trim(uri);

	if (!(Take(uri, "quack://") || Take(uri, "quack:"))) {
		throw InvalidInputException("Invalid DuckDB Quack RPC URI, needs to start with 'quack:'");
	}
	// what is in front of the path names the server, which is case-insensitive; the path is not
	auto server = StringUtil::Lower(TakeUntil(uri, '/'));

	ParsedUri result;
	result.ipv6 = Take(server, "[");
	result.host = TakeUntil(server, result.ipv6 ? ']' : ':');
	if (result.ipv6 && !Take(server, "]")) {
		throw InvalidInputException("Invalid IPv6 URL, missing ']'");
	}
	if (result.host.empty()) {
		throw InvalidInputException("Missing hostname");
	}
	if (result.host.find_first_of("?#@[] \t") != string::npos) {
		throw InvalidInputException("Invalid hostname \"%s\"", result.host);
	}

	if (Take(server, ":")) {
		result.port = ParsePort(server);
	} else if (!server.empty()) {
		throw InvalidInputException("Invalid Quack URI \"%s\": unexpected \"%s\" after the host", uri_p, server);
	}

	if (!uri.empty()) {
		if (!IsValidPath(uri)) {
			throw InvalidInputException("Invalid path \"%s\" - must be made of segments of letters, digits, '-', "
			                            "'.', '_' and '~', separated by '/'",
			                            uri);
		}
		if (StringUtil::EndsWith(uri, "/")) {
			uri.pop_back();
		}
		result.prefix = std::move(uri);
	}
	return result;
}

//! The host the way it is written in a URI.
string UriHost(bool ipv6, const string &host) {
	return ipv6 ? "[" + host + "]" : host;
}

//! The server the way it is written in a canonical URI.
string UriServer(bool ipv6, const string &host, uint16_t port) {
	return "quack:" + UriHost(ipv6, host) + ":" + std::to_string(port);
}

} // namespace

QuackAddress::QuackAddress(const string &uri) {
	auto parsed = ParseUri(uri);
	ipv6 = parsed.ipv6;
	host = std::move(parsed.host);
	port = parsed.port.value_or(DEFAULT_PORT);
	prefix = std::move(parsed.prefix);
}

bool QuackAddress::operator==(const QuackAddress &other) const {
	return SameServer(other) && prefix == other.prefix;
}

bool QuackAddress::SameServer(const QuackAddress &other) const {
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

string QuackAddress::HttpOrigin(bool ssl) const {
	return StringUtil::Format("http%s://%s:%d", ssl ? "s" : "", UriHost(ipv6, host), port);
}

string QuackAddress::HttpUrl(bool ssl) const {
	return HttpOrigin(ssl) + prefix;
}

string QuackAddress::EndpointPath() const {
	return prefix + QUACK_ROUTE;
}

string QuackAddress::HttpEndpoint(bool ssl) const {
	return HttpOrigin(ssl) + EndpointPath();
}

string QuackAddress::ToString() const {
	return UriServer(ipv6, host, port) + prefix;
}

QuackScope::QuackScope(const string &scope_p) : canonical(ALL_SERVERS) {
	auto scope = StringUtil::Lower(scope_p);
	StringUtil::Trim(scope);
	if (scope.empty() || scope == "quack:" || scope == "quack://") {
		return;
	}
	auto parsed = ParseUri(scope_p);
	if (!parsed.port && parsed.prefix.empty()) {
		canonical += UriHost(parsed.ipv6, parsed.host);
		return;
	}
	canonical = UriServer(parsed.ipv6, parsed.host, parsed.port.value_or(QuackAddress::DEFAULT_PORT)) + parsed.prefix;
}

QuackScope QuackScope::Endpoint(const QuackAddress &address) {
	return QuackScope(address.ToString());
}

QuackScope QuackScope::Server(const QuackAddress &address) {
	// not address.ToString(): that names the prefix as well
	return QuackScope(UriServer(address.IPv6(), address.Host(), address.Port()));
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
