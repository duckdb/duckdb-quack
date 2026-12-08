#include "common/quack_tls.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <openssl/encoder.h>
#include <openssl/evp.h>
#include <openssl/dh.h>
#include <openssl/rsa.h>
#include <openssl/x509.h>
#include <openssl/pem.h>

#include <cstring>

namespace duckdb {

string QuackTls::CertificateFingerprint(const string &cert_filename) {
	unique_ptr<BIO, decltype(&BIO_free_all)> file(BIO_new_file(cert_filename.c_str(), "rb"), BIO_free_all);
	if (!file) {
		throw IOException("Failed to open certificate file %s", cert_filename);
	}
	unique_ptr<X509, decltype(&X509_free)> certificate(PEM_read_bio_X509(file.get(), nullptr, nullptr, nullptr),
	                                                   X509_free);
	if (!certificate) {
		throw IOException("Failed to read a PEM certificate from %s", cert_filename);
	}
	return CertificateFingerprint(certificate.get());
}

string QuackTls::CertificateFingerprint(x509_st *certificate) {
	unsigned char digest[EVP_MAX_MD_SIZE];
	unsigned int digest_length = 0;
	if (!X509_digest(certificate, EVP_sha256(), digest, &digest_length)) {
		throw IOException("Failed to compute certificate fingerprint");
	}
	// two hex digits per byte, separated by colons
	string result;
	for (unsigned int i = 0; i < digest_length; i++) {
		if (i > 0) {
			result += ':';
		}
		result += Blob::HEX_TABLE[digest[i] >> 4];
		result += Blob::HEX_TABLE[digest[i] & 0x0F];
	}
	return result;
}

string QuackTls::NormalizeFingerprint(const string &fingerprint) {
	auto trimmed = StringUtil::Upper(fingerprint);
	StringUtil::Trim(trimmed);

	if (StringUtil::StartsWith(trimmed, "SHA256:")) {
		trimmed = trimmed.substr(strlen("SHA256:"));
	}

	string result;
	for (auto c : trimmed) {
		if (c == ':' || c == ' ') {
			continue;
		}
		if (!StringUtil::CharacterIsHex(c)) {
			throw InvalidInputException(
			    "Invalid SSL fingerprint \"%s\": expected the SHA-256 fingerprint of the server "
			    "certificate as hex digits, optionally separated by colons",
			    fingerprint);
		}
		result += c;
	}
	if (result.size() != 64) {
		throw InvalidInputException("Invalid SSL fingerprint \"%s\": a SHA-256 fingerprint has 64 hex digits, got %llu",
		                            fingerprint, result.size());
	}

	return result;
}

} // namespace duckdb
