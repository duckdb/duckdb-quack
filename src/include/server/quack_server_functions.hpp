//===----------------------------------------------------------------------===//
//
//
// server/quack_server_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class ExtensionLoader;

struct QuackServerFunctions {
	static void Register(ExtensionLoader &loader);
};

} // namespace duckdb
