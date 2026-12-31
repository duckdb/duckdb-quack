#include "client/quack_pinned_transport.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/database.hpp"

#include <openssl/ssl.h>
#include <openssl/x509.h>

#include "common/quack_tls.hpp"

#include "httplib.hpp"

namespace duckdb {

QuackPinnedTransport::QuackPinnedTransport(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p)
    : db(db_p), endpoint(endpoint_p) {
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
	// The client refuses a body over 100 MiB by default. One value can already be larger, and the other transport takes
	// a response of any size.
	https_client->set_payload_max_length(NumericLimits<size_t>::Maximum());
}

QuackPinnedTransport::~QuackPinnedTransport() {
	// Destroying the client closes its connection: the TLS shutdown tells the server, and then waits for the
	// server to say the same. Telling it is bounded by CLOSE_TIMEOUT_SECONDS. The answer is not needed, and a
	// server that is gone never gives it, so stop receiving first: the wait then ends at once. Otherwise every
	// pooled client of a connection waits in turn.
	SetTimeout(CLOSE_TIMEOUT_SECONDS);
	auto socket = https_client->socket();
	if (socket != INVALID_SOCKET) {
#ifdef _WIN32
		shutdown(socket, SD_RECEIVE);
#else
		shutdown(socket, SHUT_RD);
#endif
	}
}

void QuackPinnedTransport::SetTimeout(idx_t seconds) {
	if (timeout_seconds.IsValid() && timeout_seconds.GetIndex() == seconds) {
		return;
	}
	auto timeout = NumericCast<time_t>(seconds);
	// Opening a connection is the same work whatever the request is, so it does not get the hours a statement
	// may take to answer. It does not get longer than the request is willing to wait either.
	auto connect_timeout = NumericCast<time_t>(MinValue<idx_t>(seconds, CONNECT_TIMEOUT_SECONDS));
	https_client->set_connection_timeout(connect_timeout, 0);
	https_client->set_read_timeout(timeout, 0);
	https_client->set_write_timeout(timeout, 0);
	// The client gives a connection these timeouts once, when it opens it, and what it does without a request
	// in hand (the TLS shutdown) waits on those alone. So the open connection has to be told as well.
	auto socket = https_client->socket();
	if (socket != INVALID_SOCKET) {
		duckdb_httplib_openssl::detail::set_socket_opt_time(socket, SOL_SOCKET, SO_RCVTIMEO, timeout, 0);
		duckdb_httplib_openssl::detail::set_socket_opt_time(socket, SOL_SOCKET, SO_SNDTIMEO, timeout, 0);
	}
	timeout_seconds = seconds;
}

string QuackPinnedTransport::Post(const QuackTransportRequest &request) {
	// A request reaches an external resource, so the file access settings decide whether it may be made. For the
	// other transport HTTPUtil::Request checks that; the error is the one that transport gives.
	auto request_url = endpoint.HttpEndpoint();
	if (!db.config.CanAccessFile(db.GetContext(), request_url, FileType::FILE_TYPE_REGULAR)) {
		throw PermissionException("Failed to send message: Cannot access \"%s\" - file system operations are disabled "
		                          "by configuration",
		                          request_url);
	}
	SetTimeout(request.timeout_seconds);
	auto result = https_client->Post(endpoint.Path(), const_char_ptr_cast(request.data), request.size, CONTENT_TYPE);
	if (!result) {
		auto error = result.error();
		if (error == duckdb_httplib_openssl::Error::SSLServerVerification) {
			throw IOException("Failed to send message: the certificate presented by %s does not match the pinned "
			                  "ssl_fingerprint",
			                  endpoint.HttpUrl());
		}
		throw IOException("Failed to send message: %s error for HTTP POST to '%s'",
		                  duckdb_httplib_openssl::to_string(error), request_url);
	}
	if (result->status != 200) {
		throw HTTPException(*result, "Failed to send message: Request returned HTTP %d for HTTP POST to '%s'",
		                    result->status, request_url);
	}
	return std::move(result->body);
}

} // namespace duckdb
