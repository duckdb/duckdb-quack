#include "server/quack_server_tls.hpp"

#include "common/quack_tls.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/unique_ptr.hpp"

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
constexpr long CERTIFICATE_DAYS_VALID = 3650;
constexpr long SECONDS_PER_DAY = 24 * 60 * 60;
//! The name the certificate is issued to
constexpr const char *COMMON_NAME = "localhost";

//! The given directory, else `<home>/.duckdb/extension_data/quack`; created if missing.
string ResolveCertificateDirectory(FileSystem &fs, const string &directory_p) {
	auto directory =
	    directory_p.empty() ? fs.JoinPath(fs.GetHomeDirectory(), ".duckdb", "extension_data", "quack") : directory_p;
	if (!fs.DirectoryExists(directory)) {
		fs.CreateDirectoriesRecursive(directory);
	}
	return directory;
}

//! Releases OpenSSL objects with the function OpenSSL provides for each type, so that a unique_ptr can own them.
struct OpenSSLDeleter {
	void operator()(EVP_PKEY *key) const {
		EVP_PKEY_free(key);
	}
	void operator()(X509 *certificate) const {
		X509_free(certificate);
	}
	void operator()(X509_NAME *name) const {
		X509_NAME_free(name);
	}
	void operator()(BIO *file) const {
		BIO_free_all(file);
	}
};

template <class T>
using OpenSSLPtr = unique_ptr<T, OpenSSLDeleter>;

//! OpenSSL reports failure through return values: this turns a failed step into an exception.
void Require(bool succeeded, const string &step) {
	if (!succeeded) {
		throw IOException("Failed to generate a certificate: could not %s", step);
	}
}

OpenSSLPtr<EVP_PKEY> GenerateKey() {
	OpenSSLPtr<EVP_PKEY> key(EVP_RSA_gen(RSA_KEY_LENGTH));
	Require(key != nullptr, "generate an RSA key");
	return key;
}

//! The name "CN=localhost": whom the certificate identifies.
OpenSSLPtr<X509_NAME> CreateCertificateName() {
	OpenSSLPtr<X509_NAME> name(X509_NAME_new());
	Require(name != nullptr, "create the certificate name");
	// -1, -1, 0: the text is null-terminated, and is appended to the name as an entry of its own
	auto added =
	    X509_NAME_add_entry_by_txt(name.get(), "CN", MBSTRING_ASC, const_data_ptr_cast(COMMON_NAME), -1, -1, 0);
	Require(added == 1, "fill in the certificate name");
	return name;
}

//! A certificate that holds the public half of `key` and is signed with its private half.
OpenSSLPtr<X509> CreateSelfSignedCertificate(EVP_PKEY &key) {
	OpenSSLPtr<X509> certificate(X509_new());
	Require(certificate != nullptr, "create the certificate");
	auto cert = certificate.get();

	// Self-signed means the certificate is issued by whom it identifies: one name is both subject and issuer.
	// The name is built on its own and copied into the certificate, whose own names are read-only
	// (X509_get_subject_name() returns a const name as of OpenSSL 4).
	auto name = CreateCertificateName();
	Require(X509_set_subject_name(cert, name.get()) == 1, "set the certificate subject");
	Require(X509_set_issuer_name(cert, name.get()) == 1, "set the certificate issuer");

	Require(ASN1_INTEGER_set(X509_get_serialNumber(cert), 1) == 1, "set the certificate serial number");
	// valid from now on, for CERTIFICATE_DAYS_VALID days
	Require(X509_gmtime_adj(X509_getm_notBefore(cert), 0) != nullptr, "set the certificate start date");
	Require(X509_gmtime_adj(X509_getm_notAfter(cert), CERTIFICATE_DAYS_VALID * SECONDS_PER_DAY) != nullptr,
	        "set the certificate expiry date");

	Require(X509_set_pubkey(cert, &key) == 1, "set the certificate public key");
	// X509_sign returns the size of the signature, 0 if it could not sign
	Require(X509_sign(cert, &key, EVP_sha256()) != 0, "sign the certificate");
	return certificate;
}

OpenSSLPtr<BIO> OpenPemFile(const string &filename) {
	OpenSSLPtr<BIO> file(BIO_new_file(filename.c_str(), "wb"));
	Require(file != nullptr, "create " + filename);
	return file;
}

void WritePrivateKey(const string &filename, EVP_PKEY &key) {
	auto file = OpenPemFile(filename);
	// the nullptr arguments are the cipher and passphrase: the key is stored unencrypted
	Require(PEM_write_bio_PrivateKey_traditional(file.get(), &key, nullptr, nullptr, 0, nullptr, nullptr) == 1,
	        "write " + filename);
}

void WriteCertificate(const string &filename, X509 &certificate) {
	auto file = OpenPemFile(filename);
	Require(PEM_write_bio_X509(file.get(), &certificate) == 1, "write " + filename);
}

//! Writes a new RSA private key and a self-signed certificate for it, as PEM files.
void GenerateCertificate(const string &cert_filename, const string &private_key_filename) {
	auto key = GenerateKey();
	auto certificate = CreateSelfSignedCertificate(*key);
	WritePrivateKey(private_key_filename, *key);
	WriteCertificate(cert_filename, *certificate);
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
