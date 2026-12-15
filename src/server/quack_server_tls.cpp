#include "server/quack_server_tls.hpp"

#include "common/quack_tls.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

namespace duckdb {

namespace {

constexpr const char *CERTIFICATE_FILE = "server.pem";
constexpr const char *PRIVATE_KEY_FILE = "private_key.pem";
constexpr int RSA_KEY_LENGTH = 4096;
constexpr long CERTIFICATE_DAYS_VALID = 3650;
constexpr long SECONDS_PER_DAY = 24 * 60 * 60;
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

//! Releases OpenSSL objects with the function OpenSSL provides for each type. This makes it more ergonomic to use in
//! combination with unique_ptr.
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
	auto added =
	    X509_NAME_add_entry_by_txt(name.get(), "CN", MBSTRING_ASC, const_data_ptr_cast(COMMON_NAME), -1, -1, 0);
	Require(added == 1, "fill in the certificate name");
	return name;
}

OpenSSLPtr<X509> CreateSelfSignedCertificate(EVP_PKEY &key) {
	OpenSSLPtr<X509> certificate(X509_new());
	Require(certificate != nullptr, "create the certificate");
	auto cert = certificate.get();

	auto name = CreateCertificateName();
	Require(X509_set_subject_name(cert, name.get()) == 1, "set the certificate subject");
	Require(X509_set_issuer_name(cert, name.get()) == 1, "set the certificate issuer");

	Require(ASN1_INTEGER_set(X509_get_serialNumber(cert), 1) == 1, "set the certificate serial number");
	Require(X509_gmtime_adj(X509_getm_notBefore(cert), 0) != nullptr, "set the certificate start date");
	Require(X509_gmtime_adj(X509_getm_notAfter(cert), CERTIFICATE_DAYS_VALID * SECONDS_PER_DAY) != nullptr,
	        "set the certificate expiry date");

	Require(X509_set_pubkey(cert, &key) == 1, "set the certificate public key");
	Require(X509_sign(cert, &key, EVP_sha256()) != 0, "sign the certificate");
	return certificate;
}

//! An in-memory file for OpenSSL to write to.
OpenSSLPtr<BIO> CreateMemoryFile() {
	OpenSSLPtr<BIO> file(BIO_new(BIO_s_mem()));
	Require(file != nullptr, "allocate memory");
	return file;
}

string Contents(BIO &memory_file) {
	char *data = nullptr;
	auto size = BIO_get_mem_data(&memory_file, &data);
	return string(data, NumericCast<idx_t>(size));
}

//! The key as PEM text, unencrypted.
string ToPem(EVP_PKEY &key) {
	auto file = CreateMemoryFile();
	Require(PEM_write_bio_PrivateKey_traditional(file.get(), &key, nullptr, nullptr, 0, nullptr, nullptr) == 1,
	        "encode the private key");
	return Contents(*file);
}

string ToPem(X509 &certificate) {
	auto file = CreateMemoryFile();
	Require(PEM_write_bio_X509(file.get(), &certificate) == 1, "encode the certificate");
	return Contents(*file);
}

//! Creates a file, which must not exist yet: an existing file is never overwritten.
void WriteNewFile(FileSystem &fs, const string &filename, const string &contents, FileOpenFlags extra_flags = {}) {
	auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
	             FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE | extra_flags;
	BufferedFileWriter writer(fs, filename, flags);
	try {
		writer.WriteData(const_data_ptr_cast(contents.data()), contents.size());
		// a file system can report a failed write only when the file is synced or closed
		writer.Sync();
		writer.Close();
	} catch (...) {
		fs.TryRemoveFile(filename);
		throw;
	}
}

//! Writes a new RSA private key and a self-signed certificate for it, as PEM files.
void GenerateCertificate(FileSystem &fs, const string &cert_filename, const string &private_key_filename) {
	auto key = GenerateKey();
	auto certificate = CreateSelfSignedCertificate(*key);

	// private: only its owner can read the key file, from the moment it is created
	WriteNewFile(fs, private_key_filename, ToPem(*key), FileFlags::FILE_FLAGS_PRIVATE);
	try {
		WriteNewFile(fs, cert_filename, ToPem(*certificate));
	} catch (...) {
		// do not leave a key without its certificate behind
		fs.TryRemoveFile(private_key_filename);
		throw;
	}
}

string ReadFile(FileSystem &fs, const string &filename) {
	auto handle = fs.OpenFile(filename, FileFlags::FILE_FLAGS_READ);
	string contents(handle->GetFileSize(), '\0');
	handle->Read(&contents[0], contents.size(), 0);
	return contents;
}

//! The certificates in PEM text, in order. Empty when it holds none, or one that is malformed.
vector<OpenSSLPtr<X509>> ParseCertificates(const string &pem) {
	OpenSSLPtr<BIO> file(BIO_new_mem_buf(pem.data(), NumericCast<int>(pem.size())));
	vector<OpenSSLPtr<X509>> certificates;
	ERR_clear_error();
	while (file) {
		OpenSSLPtr<X509> certificate(PEM_read_bio_X509(file.get(), nullptr, nullptr, nullptr));
		if (!certificate) {
			break;
		}
		certificates.push_back(std::move(certificate));
	}
	// reading past the last certificate fails with "no start line"; any other failure is a malformed certificate
	auto error = ERR_peek_last_error();
	ERR_clear_error();
	if (ERR_GET_LIB(error) != ERR_LIB_PEM || ERR_GET_REASON(error) != PEM_R_NO_START_LINE) {
		certificates.clear();
	}
	return certificates;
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
		GenerateCertificate(fs, cert_file, key_file);
	}

	return {cert_file, key_file};
}

string QuackServerCertificate::ReadCertificate(FileSystem &fs) const {
	return ReadFile(fs, cert_file);
}

string QuackServerCertificate::ReadPrivateKey(FileSystem &fs) const {
	return ReadFile(fs, key_file);
}

string QuackServerCertificate::Fingerprint(FileSystem &fs) const {
	auto certificates = ParseCertificates(ReadCertificate(fs));
	if (certificates.empty()) {
		throw IOException("Failed to read a PEM certificate from %s", cert_file);
	}
	return QuackTls::CertificateFingerprint(certificates.front().get());
}

void QuackServerCertificate::AddIntermediates(ssl_ctx_st &context, const string &certificate_pem) const {
	auto certificates = ParseCertificates(certificate_pem);
	if (certificates.empty()) {
		throw IOException("Failed to read the PEM certificates in %s", cert_file);
	}
	// the first certificate is the server's own
	for (idx_t i = 1; i < certificates.size(); i++) {
		if (SSL_CTX_add1_chain_cert(&context, certificates[i].get()) != 1) {
			throw IOException("Failed to serve with the intermediate certificates in %s", cert_file);
		}
	}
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
