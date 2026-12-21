#include "client/quack_pinned_transport.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/database.hpp"

#include <openssl/ssl.h>
#include <openssl/x509.h>

#include "common/quack_tls.hpp"

#include "httplib.hpp"

namespace duckdb {

QuackPinnedTransport::QuackPinnedTransport(DatabaseInstance &db, const QuackClientEndpoint &endpoint_p)
    : endpoint(endpoint_p) {
	D_ASSERT(endpoint.Ssl() && !endpoint.SslFingerprint().empty());
	https_client = make_uniq<duckdb_httplib_openssl::Client>(endpoint.HttpUrl());
	// The pin is the whole trust decision: accept exactly the certificate with this fingerprint, reject
	// anything else. Accepting here also skips the CA and hostname checks, which a self-signed
	// certificate cannot pass anyway.
	auto expected_fingerprint = endpoint.SslFingerprint();
	https_client->set_session_verifier([expected_fingerprint](duckdb_httplib_openssl::tls::session_t session)
	                                       -> duckdb_httplib_openssl::SSLVerifierResponse {
		auto ssl = static_cast<SSL *>(session);
		auto cert = SSL_get1_peer_certificate(ssl);
		if (!cert) {
			return duckdb_httplib_openssl::SSLVerifierResponse::CertificateRejected;
		}
		auto fingerprint = QuackTls::NormalizeFingerprint(QuackTls::CertificateFingerprint(cert));
		X509_free(cert);
		return fingerprint == expected_fingerprint ? duckdb_httplib_openssl::SSLVerifierResponse::CertificateAccepted
		                                           : duckdb_httplib_openssl::SSLVerifierResponse::CertificateRejected;
	});
	duckdb_httplib_openssl::Headers extra_headers;
	for (auto &header : endpoint.ExtraHttpHeaders()) {
		extra_headers.insert(header);
	}
	https_client->set_default_headers(std::move(extra_headers));
	https_client->set_keep_alive(true);
	https_client->set_tcp_nodelay(true);
	// Same knob the httpfs transport honors, so a caller that raised http_timeout for long requests
	// gets the same bound here (seconds).
	Value timeout_val;
	if (db.TryGetCurrentSetting("http_timeout", timeout_val) && !timeout_val.IsNull()) {
		auto timeout_seconds = NumericCast<time_t>(timeout_val.GetValue<uint64_t>());
		https_client->set_connection_timeout(timeout_seconds, 0);
		https_client->set_read_timeout(timeout_seconds, 0);
		https_client->set_write_timeout(timeout_seconds, 0);
	}
}

QuackPinnedTransport::~QuackPinnedTransport() {
}

string QuackPinnedTransport::Post(const QuackTransportRequest &request) {
	if (request.teardown) {
		// see QuackHttpUtilTransport::EnsureHttpParams: the final DisconnectMessage must not hang on a dead peer
		https_client->set_connection_timeout(2, 0);
		https_client->set_read_timeout(2, 0);
		https_client->set_write_timeout(2, 0);
	}
	auto result =
	    https_client->Post(endpoint.Path(), const_char_ptr_cast(request.data), request.size, "application/vnd.duckdb");
	if (!result) {
		auto error = result.error();
		if (error == duckdb_httplib_openssl::Error::SSLServerVerification) {
			throw IOException("Failed to send message: the certificate presented by %s does not match the pinned "
			                  "ssl_fingerprint",
			                  endpoint.HttpUrl());
		}
		throw IOException("Failed to send message: %s error for HTTP POST to '%s'",
		                  duckdb_httplib_openssl::to_string(error), endpoint.HttpEndpoint());
	}
	if (result->status != 200) {
		throw IOException("Failed to send message: HTTP %d for HTTP POST to '%s'", result->status,
		                  endpoint.HttpEndpoint());
	}
	return std::move(result->body);
}

} // namespace duckdb
