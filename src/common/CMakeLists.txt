add_library(quack_common OBJECT quack_address.cpp quack_common_functions.cpp
                                quack_namegen.cpp quack_tls.cpp)
set(EXTENSION_SOURCES
    ${EXTENSION_SOURCES} $<TARGET_OBJECTS:quack_common>
    PARENT_SCOPE)
