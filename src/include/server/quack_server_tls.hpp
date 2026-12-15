//===----------------------------------------------------------------------===//
//
//
// server/quack_server_tls.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"
#include <cstdint>

struct ssl_ctx_st;

namespace duckdb {

class ClientContext;
class FileSystem;

//! The certificate and private key a server presents, as a pair of PEM files.
struct QuackServerCertificate {
	static bool Exists(FileSystem &fs, const string &cert_file, const string &key_file);
	static QuackServerCertificate GetOrGenerate(FileSystem &fs, const string &directory_p, bool &generated);

	//! SHA-256 fingerprint of the certificate.
	string Fingerprint(FileSystem &fs) const;
	//! Makes an OpenSSL server context (an SSL_CTX) present this pair: the certificate, the chain that follows it
	//! in its file, and the private key. Returns the fingerprint of the certificate.
	string Install(FileSystem &fs, ssl_ctx_st &context) const;

	string cert_file;
	string key_file;
};

//! TLS configuration for a Quack server.
class QuackServerTlsConfig {
public:
	static QuackServerTlsConfig Disabled();
	static QuackServerTlsConfig DefaultCertificate();
	static QuackServerTlsConfig Certificate(FileSystem &fs, string cert_file, string key_file);

public:
	//! Whether the server listens over HTTPS.
	bool Enabled() const {
		return mode != Mode::DISABLED;
	}
	//! During execute, (generate and) select the certificate which the server uses. This function has side effects so
	//! it should not be executed during bind.
	QuackServerCertificate ResolveCertificate(FileSystem &fs) const;

private:
	enum class Mode : uint8_t { DISABLED, DEFAULT_CERTIFICATE, CERTIFICATE };

	QuackServerTlsConfig(Mode mode_p, QuackServerCertificate cert_p) : mode(mode_p), cert(std::move(cert_p)) {
	}

private:
	Mode mode;
	QuackServerCertificate cert;
};

} // namespace duckdb
