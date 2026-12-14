//===----------------------------------------------------------------------===//
//                         DuckDB
//
// quack_secret.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {

class ExtensionLoader;
class QuackAddress;

//! Resolution of `quack` secrets, shared by the server side (quack_serve) and the client side (ATTACH).
class QuackSecret {
public:
	//! The name of the quack secret type
	static constexpr const char *TYPE = "quack";
	//! The name DuckDB gives an unnamed `CREATE SECRET (TYPE quack, ...)`, i.e. the default quack secret
	static constexpr const char *DEFAULT_NAME = "__default_quack";

	//! Registers the `quack` secret type and the function that creates one from `CREATE SECRET`.
	static void Register(ExtensionLoader &loader);

	//! The secret to use and the address it leads to.
	//!
	//! The secret is the one that was named, else the one whose scope matches the address. Without an address
	//! that is the default address; if nothing is scoped to it and no token was passed, a lone quack secret is
	//! taken to be the default one. `secret` is left empty when there is none, which is only possible without
	//! a name.
	//!
	//! The address is the one that was passed, else the one the secret is scoped to, else the default. A
	//! secret scoped to nothing more specific than `quack:` matches every server, so it names none.
	//!
	//! A token that was passed is for one server, and without an address that is the server at the default
	//! address.
	static QuackAddress Resolve(ClientContext &context, const optional<QuackAddress> &address,
	                            const optional<string> &token, optional_ptr<const Value> secret_name,
	                            unique_ptr<SecretEntry> &secret);
	//! The token to use: the one that was passed, else the one of the secret. Returns false if there is
	//! neither, which is for the caller to handle.
	static bool TryResolveToken(const optional<string> &token, optional_ptr<const Value> secret_name,
	                            optional_ptr<const SecretEntry> secret, string &result);
	//! The token stored in the secret - throws when the secret does not carry one
	static string GetToken(const SecretEntry &entry);
	//! The pinned server certificate fingerprint stored in the secret, if any
	static bool TryGetSslFingerprint(const SecretEntry &entry, string &result);
	//! The EXTRA_HTTP_HEADERS stored in the secret; empty when it has none
	static case_insensitive_map_t<string> GetExtraHttpHeaders(const SecretEntry &entry);
	//! Persist `token` as the default quack secret, so later sessions and clients pick it up without being
	//! told the token. Does nothing when a secret of that name already exists.
	static void CreateDefault(ClientContext &context, const string &token);
};

} // namespace duckdb
