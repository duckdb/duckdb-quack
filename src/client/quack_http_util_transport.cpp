#include "client/quack_http_util_transport.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

QuackHttpUtilTransport::QuackHttpUtilTransport(ClientContext &context, const QuackClientEndpoint &endpoint_p)
    : db(*context.db), endpoint(endpoint_p) {
	// first, so that an extra header of the same name does not replace it
	headers.InsertIfAbsent("Content-Type", CONTENT_TYPE);
	for (auto &header : endpoint.ExtraHttpHeaders()) {
		headers.InsertIfAbsent(header.first, header.second);
	}
	auto &http_util = HTTPUtil::Get(db);
	auto request_url = endpoint.HttpEndpoint();
	if (context.transaction.HasActiveTransaction()) {
		http_params = http_util.InitializeParameters(context, request_url);
	} else {
		// COMMIT and ROLLBACK are sent when the transaction is already gone, and looking up a secret needs one
		http_params = http_util.InitializeParameters(db, request_url);
	}
	// A server never redirects. Following one would send the token and the data to whatever address is in the answer.
	http_params->follow_location = false;
	// Quack owns the retries and the timeout: the HTTP settings for them do not apply.
	http_params->retries = 0;
	http_params->timeout_usec = 0;
}

QuackHttpUtilTransport::~QuackHttpUtilTransport() {
}

void QuackHttpUtilTransport::ApplyRequestSettings(const QuackTransportRequest &request) {
	http_params->logger = request.logger;
	if (http_params->timeout == request.timeout_seconds) {
		return;
	}
	http_params->timeout = request.timeout_seconds;
	if (http_client) {
		// A client takes its settings from the parameters when it is made. The one we keep was made with the
		// previous timeout, so hand it the parameters again. Only when the timeout changes: taking parameters
		// is not free for every client. If it fails the client may be left with either timeout, while the
		// parameters already say the new one: drop it, the next request makes one.
		try {
			http_client->Initialize(*http_params);
		} catch (...) {
			http_client.reset();
			throw;
		}
	}
}

string QuackHttpUtilTransport::Post(const QuackTransportRequest &request) {
	ApplyRequestSettings(request);
	auto &http_util = HTTPUtil::Get(db);
	auto request_url = endpoint.HttpEndpoint();
	PostRequestInfo post_request(request_url, headers, *http_params, request.data, request.size);
	unique_ptr<HTTPResponse> response;
	try {
		response = http_util.Request(post_request, http_client);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::INVALID) {
			// not an exception of DuckDB, so it has no type
			throw IOException("Failed to send message: %s", error.RawMessage());
		}
		error.Throw("Failed to send message: ");
	}
	if (!response || !response->Success()) {
		string error = response ? response->GetError() : "no response";
		throw IOException("Failed to send message: %s", error);
	}
	return std::move(post_request.buffer_out);
}

} // namespace duckdb
