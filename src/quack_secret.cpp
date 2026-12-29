#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include "common/quack_address.hpp"
#include "common/quack_tls.hpp"
#include "quack_secret.hpp"

namespace duckdb {

namespace {

//! Fetch the quack secret from the catalog, if it does not exist or if there are more do not return anything.
unique_ptr<SecretEntry> FindSingleSecret(ClientContext &context, CatalogTransaction transaction) {
	unique_ptr<SecretEntry> result;
	for (auto &entry : SecretManager::Get(context).AllSecrets(transaction)) {
		if (entry.secret->GetType() != QuackSecret::TYPE) {
			continue;
		}
		if (result) {
			return nullptr;
		}
		result = make_uniq<SecretEntry>(entry);
	}
	return result;
}

//! Returns the secret that has exactly this scope, if there is one.
unique_ptr<SecretEntry> FindByScope(ClientContext &context, const QuackScope &scope) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto match = SecretManager::Get(context).LookupSecret(transaction, scope.ToString(), QuackSecret::TYPE);
	if (!match.HasMatch()) {
		return nullptr;
	}
	// The secret manager matches by prefix, so only accept the secret if it has the scope that was asked for.
	for (auto &stored_scope : match.GetSecret().GetScope()) {
		if (stored_scope == scope.ToString()) {
			return std::move(match.secret_entry);
		}
	}
	return nullptr;
}

//! The secret that was named, else the one with the most specific scope that covers `address`. Returns nullptr
//! when there is no such secret, which is only possible without a name.
unique_ptr<SecretEntry> Find(ClientContext &context, optional_ptr<const Value> secret_name,
                             const QuackAddress &address) {
	if (!secret_name) {
		// from the most to the least specific scope
		for (auto &scope : {QuackScope::Endpoint(address), QuackScope::Server(address), QuackScope::Host(address),
		                    QuackScope(QuackScope::ALL_SERVERS)}) {
			if (auto secret = FindByScope(context, scope)) {
				return secret;
			}
		}
		return nullptr;
	}
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto name = secret_name->GetValue<string>();
	if (name.empty()) {
		throw InvalidInputException("secret cannot be empty");
	}
	auto entry = secret_manager.GetSecretByName(transaction, name);
	if (!entry) {
		throw InvalidInputException("Secret with name \"%s\" not found", name);
	}
	if (entry->secret->GetType() != QuackSecret::TYPE) {
		throw InvalidInputException("Secret \"%s\" has type \"%s\" - a secret of type \"quack\" is required", name,
		                            entry->secret->GetType().GetIdentifierName());
	}
	return entry;
}

//! Returns the address scoped to the secret. If there are multiple scopes, or the scope is a catch-all return nothing.
optional<QuackAddress> ScopeAddress(const SecretEntry &entry) {
	optional<QuackAddress> result;
	for (auto &scope : entry.secret->GetScope()) {
		auto scope_address = QuackScope(scope).Address();
		if (!scope_address) {
			continue;
		}
		if (result && !(*scope_address == *result)) {
			throw InvalidInputException("Secret \"%s\" is scoped to multiple endpoints (%s and %s) - specify the URI "
			                            "explicitly to choose one",
			                            entry.secret->GetName().GetIdentifierName(), result->ToString(),
			                            scope_address->ToString());
		}
		result = scope_address;
	}
	return result;
}

unique_ptr<BaseSecret> CreateQuackSecretFromConfig(ClientContext &, CreateSecretInput &input) {
	vector<string> scope;
	for (auto &entry : input.scope) {
		scope.push_back(QuackScope(entry).ToString());
	}
	if (scope.empty()) {
		scope.emplace_back(QuackScope::ALL_SERVERS);
	}

	auto secret = make_uniq<KeyValueSecret>(scope, input.type, input.provider, input.name);
	for (auto &key : {"token", "extra_http_headers", "ssl_fingerprint"}) {
		if (secret->TrySetValue(key, input) && secret->secret_map[key].IsNull()) {
			secret->secret_map.erase(key);
		}
	}

	// normalize the fingerprint here so we fail during `CREATE SECRET`
	Value fingerprint;
	if (secret->TryGetValue("ssl_fingerprint", fingerprint)) {
		secret->secret_map["ssl_fingerprint"] = QuackTls::NormalizeFingerprint(fingerprint.ToString());
	}

	secret->redact_keys = {"token"};
	return std::move(secret);
}

} // namespace

void QuackSecret::Register(ExtensionLoader &loader) {
	SecretType secret_type;
	secret_type.name = Identifier(TYPE);
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	secret_type.extension = "quack";
	loader.RegisterSecretType(secret_type);

	CreateSecretFunction config_fun = {TYPE, "config", CreateQuackSecretFromConfig};
	config_fun.named_parameters["token"] = LogicalType::VARCHAR;
	config_fun.named_parameters["extra_http_headers"] = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	config_fun.named_parameters["ssl_fingerprint"] = LogicalType::VARCHAR;
	loader.RegisterFunction(config_fun);
}

QuackAddress QuackSecret::Resolve(ClientContext &context, const optional<QuackAddress> &address,
                                  const optional<string> &token, optional_ptr<const Value> secret_name,
                                  unique_ptr<SecretEntry> &secret) {
	if (address) {
		secret = Find(context, secret_name, *address);
		return *address;
	}

	QuackAddress default_address(QuackAddress::DEFAULT_URI);
	secret = Find(context, secret_name, default_address);
	if (token) {
		// If a token is supplied without an address, use the default to prevent the client from sending the token to
		// another configured address.
		return default_address;
	}
	if (!secret) {
		// If we did not find a secret for the default scope, interpret a preexisting secret, if it is the only one.
		secret = FindSingleSecret(context, CatalogTransaction::GetSystemCatalogTransaction(context));
	}
	if (!secret) {
		return default_address;
	}

	auto scope_address = ScopeAddress(*secret);
	if (!scope_address) {
		return default_address;
	}
	return *scope_address;
}

void QuackSecret::CreateDefault(ClientContext &context, const string &token) {
	CreateSecretInput input;
	input.type = Identifier(TYPE);
	input.name = Identifier(DEFAULT_NAME);
	// an empty scope leaves the catch-all `quack:` default in place, exactly like an unnamed CREATE SECRET
	input.options["token"] = Value(token);
	input.persist_type = SecretPersistType::PERSISTENT;
	// the secret is a convenience, so a name that is already taken is not worth failing the server over
	input.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	SecretManager::Get(context).CreateSecret(context, input);
}

bool QuackSecret::TryResolveToken(const optional<string> &token, optional_ptr<const Value> secret_name,
                                  optional_ptr<const SecretEntry> secret, string &result) {
	if (token && secret_name) {
		throw InvalidInputException("Cannot specify both token and secret - the secret supplies the token");
	}
	if (token) {
		result = *token;
		return true;
	}
	if (secret) {
		result = GetToken(*secret);
		return true;
	}
	return false;
}

string QuackSecret::GetToken(const SecretEntry &entry) {
	auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*entry.secret);
	Value token_value;
	if (!kv_secret.TryGetValue("token", token_value) || token_value.IsNull()) {
		throw InvalidInputException("Quack secret \"%s\" does not contain a token",
		                            entry.secret->GetName().GetIdentifierName());
	}
	return token_value.ToString();
}

bool QuackSecret::TryGetSslFingerprint(const SecretEntry &entry, string &result) {
	auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*entry.secret);
	Value fingerprint_value;
	if (!kv_secret.TryGetValue("ssl_fingerprint", fingerprint_value) || fingerprint_value.IsNull()) {
		return false;
	}
	result = fingerprint_value.ToString();
	return !result.empty();
}

case_insensitive_map_t<string> QuackSecret::GetExtraHttpHeaders(const SecretEntry &entry) {
	auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*entry.secret);
	case_insensitive_map_t<string> result;
	Value headers_value;
	if (!kv_secret.TryGetValue("extra_http_headers", headers_value) || headers_value.IsNull()) {
		return result;
	}
	for (auto &header : MapValue::GetChildren(headers_value)) {
		auto &kv = StructValue::GetChildren(header);
		result.insert(make_pair(kv[0].ToString(), kv[1].ToString()));
	}
	return result;
}

} // namespace duckdb
