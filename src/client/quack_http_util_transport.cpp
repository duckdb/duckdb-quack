#include "client/quack_http_util_transport.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

QuackHttpUtilTransport::QuackHttpUtilTransport(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p)
    : db(db_p), endpoint(endpoint_p) {
	// first, so that an extra header of the same name does not replace it
	headers.Insert("Content-Type", CONTENT_TYPE);
	for (auto &header : endpoint.ExtraHttpHeaders()) {
		headers.Insert(header.first, header.second);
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
	http_params->timeout = HTTP_TIMEOUT_SECONDS;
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
	if (request.teardown) {
		// The final DisconnectMessage is best-effort. The transport derives its timeout from
		// http_params->timeout, which a caller may have set very high (e.g. an hour) for long-running
		// task dispatch. Against a gone or half-open peer at teardown that would block the destructor for
		// the whole timeout, so cap it hard and drop retries — a couple of seconds, then give up.
		http_params->timeout = 2;
		http_params->timeout_usec = 0;
		http_params->retries = 0;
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
