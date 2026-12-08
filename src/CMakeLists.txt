add_subdirectory(storage)
# add_subdirectory(catalog)
add_subdirectory(client)
add_subdirectory(common)
add_subdirectory(server)

add_library(
  quack_library OBJECT
  quack_rebalancer_core.cpp
  quack_rebalancer_sink.cpp
  quack_fetch_collector.cpp
  quack_clear_cache.cpp
  quack_client.cpp
  quack_extension.cpp
  quack_fetch_ahead.cpp
  quack_http_server.cpp
  quack_log.cpp
  quack_message.cpp
  quack_random.cpp
  quack_result_cache.cpp
  quack_scan.cpp
  quack_scan_from_client.cpp
  quack_secret.cpp
  quack_send_data.cpp
  quack_server.cpp
  quack_settings.cpp
  quack_storage.cpp
  quack_cancel.cpp
  serialize_quack_message.cpp)
set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES} $<TARGET_OBJECTS:quack_library>
    PARENT_SCOPE)
