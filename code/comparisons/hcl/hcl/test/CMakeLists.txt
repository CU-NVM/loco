# target_link_libraries(DistributedHashMapTest ${CMAKE_BINARY_DIR}/libhcl.so)

set(examples unordered_map_test unordered_map_string_test map_test queue_test priority_queue_test multimap_test set_test global_clock_test)

# Compile all examples
foreach (example ${examples})
    add_executable (${example} ${example}.cpp util.h )
    add_dependencies(${example} ${PROJECT_NAME})
    set_target_properties(${example} PROPERTIES ENVIRONMENT LD_PRELOAD=${CMAKE_BINARY_DIR}/libhcl.so)
    target_link_libraries(${example} ${PROJECT_NAME})
    set_target_properties (${example} PROPERTIES FOLDER test)
endforeach()

message(INFO ${CMAKE_BINARY_DIR}/libhcl.so)

