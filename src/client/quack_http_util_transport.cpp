#include "client/quack_http_util_transport.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

QuackHttpUtilTransport::QuackHttpUtilTransport(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p)
    : db(db_p), endpoint(endpoint_p) {
	// first, so that an extra header of the same name does not replace it
	headers.InsertIfAbsent("Content-Type", CONTENT_TYPE);
	for (auto &header : endpoint.ExtraHttpHeaders()) {
		headers.InsertIfAbsent(header.first, header.second);
	}
}

QuackHttpUtilTransport::~QuackHttpUtilTransport() {
}

void QuackHttpUtilTransport::EnsureHttpParams(const QuackTransportRequest &request) {
	auto context = request.context;
	if (!http_params) {
		auto &http_util = HTTPUtil::Get(db);
		auto request_url = endpoint.HttpEndpoint();
		if (context && context->transaction.HasActiveTransaction()) {
			http_params = http_util.InitializeParameters(*context, request_url);
		} else {
			http_params = http_util.InitializeParameters(db, request_url);
		}
	}
	http_params->retries = 0;
	// http_params is cached across checkouts; re-scope its logger each request so a context-less
	// teardown on a pooled client never logs under a prior query's scope.
	if (request.logger) {
		if (http_params->logger != request.logger) {
			http_params->logger = request.logger;
		}
	} else if (!context) {
		http_params->logger.reset();
	}
	if (http_params->timeout != request.timeout_seconds || http_params->timeout_usec != 0) {
		http_params->timeout = request.timeout_seconds;
		http_params->timeout_usec = 0;
		if (http_client) {
			// A client takes its settings from the parameters when it is made. The one we keep was made with
			// the previous timeout, so hand it the parameters again. If that fails the client may be left with
			// either timeout, while the parameters already say the new one: drop it, the next request makes one.
			try {
				http_client->Initialize(*http_params);
			} catch (...) {
				http_client.reset();
				throw;
			}
		}
	}
}

string QuackHttpUtilTransport::Post(const QuackTransportRequest &request) {
	EnsureHttpParams(request);
	auto &http_util = HTTPUtil::Get(db);
	auto request_url = endpoint.HttpEndpoint();
	PostRequestInfo post_request(request_url, headers, *http_params, request.data, request.size);
	unique_ptr<HTTPResponse> response;
	try {
		response = http_util.Request(post_request, http_client);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw IOException("Failed to send message: %s", error.Message());
	}
	if (!response || !response->Success()) {
		string error = response ? response->GetError() : "no response";
		throw IOException("Failed to send message: %s", error);
	}
	return std::move(post_request.buffer_out);
}

} // namespace duckdb
