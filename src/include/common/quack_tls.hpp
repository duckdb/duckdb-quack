//===----------------------------------------------------------------------===//
//
//
// common/quack_tls.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"

struct x509_st;

namespace duckdb {

struct QuackTls {
	//! SHA-256 fingerprint of a PEM certificate, colon-separated uppercase hex like `openssl x509 -fingerprint`
	static string CertificateFingerprint(const string &cert_filename);
	//! Same as above, of an in-memory certificate.
	static string CertificateFingerprint(x509_st *x509);
	//! Canonical form of a SHA-256 certificate fingerprint: 64 uppercase hex digits, no separators.
	static string NormalizeFingerprint(const string &fingerprint);
};

} // namespace duckdb
