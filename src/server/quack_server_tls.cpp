#include "server/quack_server_tls.hpp"

#include "common/quack_tls.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"

#include <functional>
#include <openssl/encoder.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/x509.h>

#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace duckdb {

namespace {

constexpr const char *CERTIFICATE_FILE = "server.pem";
constexpr const char *PRIVATE_KEY_FILE = "private_key.pem";
constexpr int RSA_KEY_LENGTH = 4096;
constexpr idx_t CERTIFICATE_DAYS_VALID = 3650;

//! The given directory, else `<home>/.duckdb/extension_data/quack`; created if missing.
string ResolveCertificateDirectory(FileSystem &fs, const string &directory_p) {
	auto directory =
	    directory_p.empty() ? fs.JoinPath(fs.GetHomeDirectory(), ".duckdb", "extension_data", "quack") : directory_p;
	if (!fs.DirectoryExists(directory)) {
		fs.CreateDirectoriesRecursive(directory);
	}
	return directory;
}

//! Writes a new RSA private key and a self-signed certificate for it, as PEM files.
void GenerateCertificate(const string &cert_filename, const string &private_key_filename) {
	// some C++ magic to clean openssl stuff up sanely

	std::function<EVP_PKEY_CTX *(int)> create_context = [](int id) -> EVP_PKEY_CTX * {
		auto ctx = EVP_PKEY_CTX_new_id(id, NULL);
		if (!ctx) {
			throw std::runtime_error("Error creating key context");
		}
		return ctx;
	};

	std::function<OSSL_ENCODER_CTX *(EVP_PKEY *, int)> create_encoder = [&](EVP_PKEY *key,
	                                                                        int selection) -> OSSL_ENCODER_CTX * {
		auto encoder = OSSL_ENCODER_CTX_new_for_pkey(key, selection, "PEM", NULL, NULL);
		if (!encoder) {
			throw std::runtime_error("Error creating encoder context");
		}
		return encoder;
	};

	std::function<BIO *(const string &)> create_bio = [](const string &filename) -> BIO * {
		auto bio = BIO_new_file(filename.data(), "wb");
		if (!bio) {
			throw std::runtime_error("Error creating bio");
		}
		return bio;
	};

	// create rsa & certificate
	{
		std::unique_ptr<EVP_PKEY_CTX, void (*)(EVP_PKEY_CTX *)> rsa_ctx {create_context(EVP_PKEY_RSA),
		                                                                 EVP_PKEY_CTX_free};

		EVP_PKEY *rsa_ptr = nullptr;
		if (EVP_PKEY_keygen_init(rsa_ctx.get()) <= 0 ||
		    EVP_PKEY_CTX_set_rsa_keygen_bits(rsa_ctx.get(), RSA_KEY_LENGTH) <= 0 ||
		    EVP_PKEY_keygen(rsa_ctx.get(), &rsa_ptr) <= 0) {
			throw std::runtime_error("Error creating RSA parameters");
		}
		std::unique_ptr<EVP_PKEY, void (*)(EVP_PKEY *)> rsa {rsa_ptr, EVP_PKEY_free};

		std::unique_ptr<OSSL_ENCODER_CTX, void (*)(OSSL_ENCODER_CTX *)> rsa_encoder {
		    create_encoder(rsa.get(), OSSL_KEYMGMT_SELECT_PRIVATE_KEY), OSSL_ENCODER_CTX_free};
		std::unique_ptr<BIO, void (*)(BIO *)> rsa_file {create_bio(private_key_filename), BIO_free_all};
		if (!OSSL_ENCODER_to_bio(rsa_encoder.get(), rsa_file.get())) {
			throw std::runtime_error("Error serializing RSA");
		}

		std::unique_ptr<X509, void (*)(X509 *)> cert {X509_new(), X509_free};

		// some cert config
		ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
		X509_gmtime_adj(X509_get_notBefore(cert.get()), 0);
		X509_gmtime_adj(X509_get_notAfter(cert.get()), CERTIFICATE_DAYS_VALID * 24 * 3600);
		// OpenSSL 4 returns a const X509_NAME from X509_get_subject_name(),
		// so build the name separately and set it as subject and issuer
		std::unique_ptr<X509_NAME, void (*)(X509_NAME *)> name {X509_NAME_new(), X509_NAME_free};
		if (!name) {
			throw std::runtime_error("Error creating certificate name");
		}

		const unsigned char common_name[] = "localhost";

		// TODO do we need this other stuff?
		// X509_NAME_add_entry_by_txt(name.get(), "C", MBSTRING_ASC, country, -1, -1, 0);
		// X509_NAME_add_entry_by_txt(name.get(), "O", MBSTRING_ASC, company, -1, -1, 0);
		X509_NAME_add_entry_by_txt(name.get(), "CN", MBSTRING_ASC, common_name, -1, -1, 0);

		if (X509_set_subject_name(cert.get(), name.get()) != 1 ||
		    X509_set_issuer_name(cert.get(), name.get()) != 1 || X509_set_pubkey(cert.get(), rsa.get()) != 1 ||
		    X509_sign(cert.get(), rsa.get(), EVP_sha256()) == 0) {
			throw std::runtime_error("Error creating certificate");
		}
		std::unique_ptr<BIO, void (*)(BIO *)> cert_file {create_bio(cert_filename), BIO_free_all};
		if (!PEM_write_bio_X509(cert_file.get(), cert.get())) {
			throw std::runtime_error("Error serializing certificate");
		}
	}
}

//! Restricts a freshly written key file to its owner, where the platform supports it.
void RestrictPermissions(const string &filename) {
#ifndef _WIN32
	// owner read/write only: the private key must not be readable by other users
	if (chmod(filename.c_str(), S_IRUSR | S_IWUSR)) {
		unlink(filename.c_str());
		throw IOException("Error setting permissions on key file %s", filename);
	}
#endif
}

} // namespace

//===--------------------------------------------------------------------===//
// QuackServerCertificate
//===--------------------------------------------------------------------===//
bool QuackServerCertificate::Exists(FileSystem &fs, const string &cert_file, const string &key_file) {
	auto has_cert = fs.FileExists(cert_file);
	auto has_key = fs.FileExists(key_file);

	if (has_cert != has_key) {
		throw InvalidConfigurationException(
		    "Incomplete certificate pair: only \"%s\" exists - remove it to generate a new pair",
		    has_cert ? cert_file : key_file);
	}

	return has_cert && has_key;
}

QuackServerCertificate QuackServerCertificate::GetOrGenerate(FileSystem &fs, const string &directory_p,
                                                             bool &generated) {
	auto directory = ResolveCertificateDirectory(fs, directory_p);
	auto cert_file = fs.JoinPath(directory, CERTIFICATE_FILE);
	auto key_file = fs.JoinPath(directory, PRIVATE_KEY_FILE);

	generated = !Exists(fs, cert_file, key_file);
	if (generated) {
		GenerateCertificate(cert_file, key_file);
		RestrictPermissions(key_file);
	}

	return {cert_file, key_file};
}

string QuackServerCertificate::Fingerprint() const {
	return QuackTls::CertificateFingerprint(cert_file);
}

//===--------------------------------------------------------------------===//
// QuackServerTlsConfig
//===--------------------------------------------------------------------===//
QuackServerTlsConfig QuackServerTlsConfig::Disabled() {
	return {Mode::DISABLED, {}};
}

QuackServerTlsConfig QuackServerTlsConfig::DefaultCertificate() {
	return {Mode::DEFAULT_CERTIFICATE, {}};
}

QuackServerTlsConfig QuackServerTlsConfig::Certificate(FileSystem &fs, string cert_file, string key_file) {
	for (auto &file : {cert_file, key_file}) {
		if (!fs.FileExists(file) || file.empty()) {
			throw InvalidInputException("Certificate file \"%s\" does not exist", file);
		}
	}
	return {Mode::CERTIFICATE, {std::move(cert_file), std::move(key_file)}};
}

QuackServerCertificate QuackServerTlsConfig::ResolveCertificate(FileSystem &fs) const {
	switch (mode) {
	case Mode::CERTIFICATE:
		return cert;
	case Mode::DEFAULT_CERTIFICATE: {
		bool generated;
		return QuackServerCertificate::GetOrGenerate(fs, {}, generated);
	}
	case Mode::DISABLED:
	default:
		throw InternalException("A server without TLS has no certificate");
	}
}

} // namespace duckdb
