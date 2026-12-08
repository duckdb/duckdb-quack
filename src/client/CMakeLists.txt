add_library(
  quack_client OBJECT
  quack_client_endpoint.cpp
)
set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES} $<TARGET_OBJECTS:quack_client>
    PARENT_SCOPE)
