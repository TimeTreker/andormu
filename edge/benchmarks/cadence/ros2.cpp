#include "probe.hpp"
#include <rclcpp/rclcpp.hpp>
#include <thread>

int main(int argc,char** argv) try {
    if (argc!=4) return 2;
    Probe probe(argv);
    rclcpp::init(1,argv);
    auto node = std::make_shared<rclcpp::Node>("andormu_cadence");
    rclcpp::executors::SingleThreadedExecutor executor;
    executor.add_node(node);
    auto timer = node->create_wall_timer(std::chrono::milliseconds(probe.period_ms),
                                         [&]{ probe.tick(); });
    std::thread worker([&]{ executor.spin(); });
    const bool done = probe.wait();
    executor.cancel();
    worker.join();
    rclcpp::shutdown();
    return done ? probe.emit("ros2") : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
