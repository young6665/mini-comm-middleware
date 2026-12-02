cmake_minimum_required(VERSION 3.16)
project(DeviceDataService LANGUAGES CXX)

find_package(Threads REQUIRED)

option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)

function(configure_target target_name)
    target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_compile_features(${target_name} PRIVATE cxx_std_17)
    target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic -Werror)
    target_link_libraries(${target_name} PRIVATE Threads::Threads)

    if(ENABLE_TSAN)
        target_compile_options(${target_name} PRIVATE -g -O1 -fsanitize=thread)
        target_link_options(${target_name} PRIVATE -fsanitize=thread)
    elseif(CMAKE_BUILD_TYPE STREQUAL "Debug")
        target_compile_options(${target_name} PRIVATE -g -O1 -fsanitize=address,undefined)
        target_link_options(${target_name} PRIVATE -fsanitize=address,undefined)
    endif()
endfunction()

add_executable(device_service src/server_main.cpp)
configure_target(device_service)

add_executable(stress_client src/stress_client.cpp)
configure_target(stress_client)

enable_testing()
add_executable(service_unit_tests tests/unit_tests.cpp)
configure_target(service_unit_tests)
add_test(NAME ServiceUnitTests COMMAND service_unit_tests)

add_executable(pubsub_bench src/pubsub_bench.cpp)
configure_target(pubsub_bench)

add_executable(test_sys_metrics tests/test_sys_metrics.cpp)
configure_target(test_sys_metrics)
add_test(NAME SysMetricsTests COMMAND test_sys_metrics)

add_executable(test_pubsub_latency tests/test_pubsub_latency.cpp)
configure_target(test_pubsub_latency)
add_test(NAME PubSubLatencyTests COMMAND test_pubsub_latency)

# 阶段 3：共享内存零拷贝环形队列单元测试与基准压测
add_executable(shm_ring_tests tests/test_shm_ring.cpp)
target_include_directories(shm_ring_tests PRIVATE include)
target_link_libraries(shm_ring_tests PRIVATE Threads::Threads rt)
add_test(NAME ShmRingTests COMMAND shm_ring_tests)

add_executable(shm_bench src/shm_bench.cpp)
target_include_directories(shm_bench PRIVATE include)
target_link_libraries(shm_bench PRIVATE Threads::Threads rt)

add_executable(telemetry_sub_client src/telemetry_sub_client.cpp)
configure_target(telemetry_sub_client)