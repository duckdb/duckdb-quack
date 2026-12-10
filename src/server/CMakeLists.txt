add_library(quack_server OBJECT quack_listen_options.cpp
                                quack_server_functions.cpp quack_server_tls.cpp)
set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES} $<TARGET_OBJECTS:quack_server>
    PARENT_SCOPE)
