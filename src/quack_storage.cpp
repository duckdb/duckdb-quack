#include <thread>

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"

#include "quack_storage.hpp"
#include "quack_client.hpp"
#include "quack_server.hpp"
#include "storage/quack_catalog.hpp"
#include "storage/quack_transaction_manager.hpp"

using namespace duckdb;

QuackStorageExtensionInfo &QuackStorageExtensionInfo::GetState(const DatabaseInstance &instance) {
	auto &config = instance.config;
	auto ext = StorageExtension::Find(config, STORAGE_EXTENSION_KEY);
	if (!ext) {
		throw std::runtime_error("Fatal error: couldn't find quack extension state.");
	}
	return *static_cast<QuackStorageExtensionInfo *>(ext->storage_info.get());
}

QuackServer &QuackStorageExtensionInfo::CreateServer(ClientContext &context, const QuackListenOptions &options) {
	auto server = make_uniq<HttpQuackServer>(context, options);

	// keyed by the address the server ended up on, which differs from the requested one for port 0
	auto key = server->ListenAddress().ToString();
	std::lock_guard<std::mutex> lock(servers_mutex);
	auto it = servers.find(key);
	if (it != servers.end()) {
		throw InvalidInputException("Server already exists for %s", key);
	}
	servers.emplace(key, std::move(server));
	return *servers[key];
}

vector<QuackStorageExtensionInfo::ServerSnapshot> QuackStorageExtensionInfo::ListServers() {
	vector<ServerSnapshot> result;
	std::lock_guard<std::mutex> lock(servers_mutex);
	result.reserve(servers.size());
	for (auto &kv : servers) {
		auto &server = *kv.second;
		auto &address = server.ListenAddress();
		ServerSnapshot snap;
		snap.listen_uri = address.ToString();
		snap.listen_url = address.HttpUrl(server.TlsEnabled());
		snap.host = address.Host();
		snap.port = address.Port();
		snap.active_connections = server.ActiveConnectionCount();
		snap.info.insert("ipv6", address.IPv6() ? "true" : "false");
		snap.info.insert("ssl", server.TlsEnabled() ? "true" : "false");
		if (server.TlsEnabled()) {
			snap.info.insert("ssl_fingerprint", server.CertificateFingerprint());
		}
		result.push_back(std::move(snap));
	}
	return result;
}

vector<QuackConnectionSnapshot> QuackStorageExtensionInfo::GetActiveConnectionSnaps() {
	vector<QuackConnectionSnapshot> result;
	std::lock_guard<std::mutex> lock(servers_mutex);
	for (auto &server_kv : servers) {
		auto &uri = server_kv.first;
		auto &server = server_kv.second;
		for (auto &snapshot : server->GetActiveConnectionSnap()) {
			snapshot.server_id = uri;
			result.push_back(std::move(snapshot));
		}
	}
	return result;
}

bool QuackStorageExtensionInfo::StopServer(const QuackAddress &listen_address) {
	unique_ptr<QuackServer> to_destroy;
	{
		std::lock_guard<std::mutex> lock(servers_mutex);
		const auto it = servers.find(listen_address.ToString());
		if (it == servers.end()) {
			return false;
		}
		to_destroy = std::move(it->second);
		servers.erase(it);
	}
	// Synchronously free the listening port
	to_destroy->StopAccepting();
	// Full destruction (httplib worker-pool join) runs off-thread
	std::thread([srv = std::move(to_destroy)]() mutable { srv.reset(); }).detach();
	return true;
}

//! A path is bare when it carries no host: `ATTACH 'quack:'` (or an empty path, once the "quack:" prefix
//! has been stripped by the ATTACH binder). The address then comes from the secret.
static bool IsBareQuackPath(const string &uri) {
	auto trimmed = uri;
	StringUtil::Trim(trimmed);
	return trimmed == "quack:" || trimmed == "quack://";
}

static unique_ptr<Catalog> QuackAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                       AttachedDatabase &db, const string &name, AttachInfo &info,
                                       AttachOptions &attach_options) {
	// writes are pushed down to the server as whole statements, so a read-only attach cannot be enforced yet
	if (attach_options.access_mode == AccessMode::READ_ONLY) {
		throw NotImplementedException("READ_ONLY is not currently supported for Quack databases - attach \"%s\" "
		                              "without the READ_ONLY option, or with (READ_WRITE)",
		                              name);
	}
	// the options the core did not consume are ours; the parser lower-cases their names
	static const unordered_set<string> KNOWN_OPTIONS {
	    "token", "secret", "disable_ssl", "ssl_fingerprint", "client_id", "heartbeat_timeout", "schema"};
	QuackClientParameters parameters;
	for (auto &entry : attach_options.options) {
		if (KNOWN_OPTIONS.find(entry.first) == KNOWN_OPTIONS.end()) {
			throw BinderException("Unrecognized option for attach \"%s\"", entry.first);
		}
		parameters.ParseOption(Identifier(entry.first), entry.second);
	}

	// info.path may or may not already carry the "quack:" prefix.
	auto uri = StringUtil::StartsWith(info.path, "quack:") ? info.path : "quack:" + info.path;
	// without a host the secret decides where to connect
	optional<QuackAddress> address;
	if (!IsBareQuackPath(uri)) {
		address = QuackAddress(uri);
	}

	string token;
	auto endpoint = QuackClientEndpoint::Resolve(context, address, parameters, token);
	string schema_filter;
	auto schema_entry = attach_options.options.find("schema");
	if (schema_entry != attach_options.options.end()) {
		if (schema_entry->second.IsNull() || schema_entry->second.GetValue<string>().empty()) {
			throw InvalidInputException("schema cannot be NULL or empty");
		}
		schema_filter = schema_entry->second.GetValue<string>();
	}

	auto client_id_entry = attach_options.options.find("client_id");
	auto client_id = QuackClient::ResolveClientId(
	    context, client_id_entry != attach_options.options.end() ? &client_id_entry->second : nullptr);
	auto heartbeat_timeout_entry = attach_options.options.find("heartbeat_timeout");
	auto heartbeat_timeout = QuackClient::ResolveHeartbeatTimeout(
	    context, heartbeat_timeout_entry != attach_options.options.end() ? &heartbeat_timeout_entry->second : nullptr);
	return make_uniq<QuackCatalog>(db, endpoint, context, token, std::move(client_id), heartbeat_timeout,
	                               std::move(schema_filter));
}

static unique_ptr<TransactionManager> QuackCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                                    AttachedDatabase &db, Catalog &catalog) {
	auto &quack_catalog = catalog.Cast<QuackCatalog>();
	return make_uniq<QuackTransactionManager>(db, quack_catalog);
}

QuackStorageExtension::QuackStorageExtension() {
	attach = QuackAttach;
	create_transaction_manager = QuackCreateTransactionManager;
}
