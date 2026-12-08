//===----------------------------------------------------------------------===//
//
//
// common/quack_common_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class ExtensionLoader;

struct QuackCommonFunctions {
	static void Register(ExtensionLoader &loader);
};

} // namespace duckdb
