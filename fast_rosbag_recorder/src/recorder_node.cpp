#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <deque>
#include <functional>
#include <iomanip>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>

#include "rcutils/allocator.h"
#include "rcutils/types/uint8_array.h"
#include "rclcpp/rclcpp.hpp"
#include "rclcpp/executors/multi_threaded_executor.hpp"
#include "generic_subscription.hpp"
#include "rosbag2_cpp/typesupport_helpers.hpp"
#include "rcpputils/shared_library.hpp"
#include "rclcpp/serialized_message.hpp"
#include "rosbag2_cpp/converter_options.hpp"
#include "rosbag2_cpp/storage_options.hpp"
#include "rosbag2_cpp/writers/sequential_writer.hpp"
#include "rosbag2_storage/serialized_bag_message.hpp"
#include "rosbag2_storage/topic_metadata.hpp"

namespace {
using SerializedBagMessage = rosbag2_storage::SerializedBagMessage;
struct QueueItem {
  bool is_topic{false};
  rosbag2_storage::TopicMetadata topic;
  std::shared_ptr<SerializedBagMessage> message;
};
std::string makeBagUri(const std::string & root) {
  const auto now = std::chrono::system_clock::now();
  const auto stamp = std::chrono::system_clock::to_time_t(now);
  std::tm tm_value{};
  localtime_r(&stamp, &tm_value);
  std::ostringstream name;
  name << root << "/rosbag2_" << std::put_time(&tm_value, "%Y%m%d_%H%M%S");
  return name.str();
}
std::shared_ptr<rcutils_uint8_array_t> copySerializedData(
  const rclcpp::SerializedMessage & source) {
  const auto & input = source.get_rcl_serialized_message();
  auto * raw = new rcutils_uint8_array_t;
  *raw = rcutils_get_zero_initialized_uint8_array();
  const auto allocator = rcutils_get_default_allocator();
  if (rcutils_uint8_array_init(raw, input.buffer_length, &allocator) != RCUTILS_RET_OK) {
    delete raw;
    throw std::runtime_error("rcutils_uint8_array_init failed");
  }
  if (input.buffer_length > 0) std::memcpy(raw->buffer, input.buffer, input.buffer_length);
  raw->buffer_length = input.buffer_length;
  return std::shared_ptr<rcutils_uint8_array_t>(raw, [](rcutils_uint8_array_t * value) {
    if (value) { rcutils_uint8_array_fini(value); delete value; }
  });
}
}  // namespace

class FastRosbagRecorder final : public rclcpp::Node {
public:
  FastRosbagRecorder() : Node("fast_rosbag_recorder") {
    output_dir_ = declare_parameter<std::string>("output_dir", "/home/ubuntu/ros2_ws/bags");
    discovery_period_ms_ = declare_parameter<int>("discovery_period_ms", 1000);
    queue_capacity_ = static_cast<std::size_t>(declare_parameter<int>("queue_capacity", 20000));
    executor_threads_ = declare_parameter<int>("executor_threads", 4);
    if (executor_threads_ < 2) throw std::runtime_error("executor_threads must be at least 2");
    if (queue_capacity_ == 0) throw std::runtime_error("queue_capacity must be greater than zero");

    bag_uri_ = makeBagUri(output_dir_);
    rosbag2_cpp::StorageOptions storage_options;
    storage_options.uri = bag_uri_;
    storage_options.storage_id = "sqlite3";
    rosbag2_cpp::ConverterOptions converter_options;
    converter_options.input_serialization_format = "cdr";
    converter_options.output_serialization_format = "cdr";
    writer_ = std::make_unique<rosbag2_cpp::writers::SequentialWriter>();
    writer_->open(storage_options, converter_options);
    writer_thread_ = std::thread(&FastRosbagRecorder::writerLoop, this);

    // Generic subscriptions share a reentrant callback group so a large image
    // callback cannot serialize delivery of every other topic. The writer remains
    // single-threaded because SequentialWriter is not thread-safe.

    subscription_callback_group_ = create_callback_group(rclcpp::CallbackGroupType::Reentrant);

    discovery_timer_ = create_wall_timer(
      std::chrono::milliseconds(std::max(250, discovery_period_ms_)),
      std::bind(&FastRosbagRecorder::discoverTopics, this));
    stats_timer_ = create_wall_timer(
      std::chrono::seconds(2), std::bind(&FastRosbagRecorder::reportStats, this));
    RCLCPP_INFO(get_logger(), "Recording discovered topics to %s (SQLite3, CDR, no compression)",
      bag_uri_.c_str());
    discoverTopics();
  }
  ~FastRosbagRecorder() override {
    if (discovery_timer_) discovery_timer_->cancel();
    stopping_.store(true);
    queue_condition_.notify_all();
    if (writer_thread_.joinable()) writer_thread_.join();
    RCLCPP_INFO(get_logger(), "Stopped: received=%llu written=%llu dropped=%llu writer_errors=%llu",
      static_cast<unsigned long long>(received_.load()),
      static_cast<unsigned long long>(written_.load()),
      static_cast<unsigned long long>(dropped_.load()),
      static_cast<unsigned long long>(writer_errors_.load()));
  }
private:
  void discoverTopics() {
    const auto graph = get_topic_names_and_types();
    for (const auto & entry : graph) {
      const auto & topic_name = entry.first;
      if (entry.second.empty()) continue;
      const std::string type_name = entry.second.front();
      {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        if (subscriptions_.find(topic_name) != subscriptions_.end()) continue;
      }
      try {
        rosbag2_storage::TopicMetadata metadata;
        metadata.name = topic_name;
        metadata.type = type_name;
        metadata.serialization_format = "cdr";
        rclcpp::QoS qos(rclcpp::KeepLast(100));
        qos.best_effort();
        qos.durability_volatile();
        QueueItem topic_item;
        topic_item.is_topic = true;
        topic_item.topic = metadata;
        if (!enqueue(std::move(topic_item))) {
          RCLCPP_ERROR(get_logger(), "Queue full registering topic %s", topic_name.c_str());
          continue;
        }
        auto type_support_library = rosbag2_cpp::get_typesupport_library(type_name, "rosidl_typesupport_cpp");
        auto type_support = rosbag2_cpp::get_typesupport_handle(
          type_name, "rosidl_typesupport_cpp", type_support_library);
        auto subscription = std::make_shared<rosbag2_transport::GenericSubscription>(
          get_node_base_interface().get(), *type_support, topic_name, qos,
          [this, topic_name, type_name](std::shared_ptr<rclcpp::SerializedMessage> message) {
            onMessage(topic_name, type_name, message);
          });
        get_node_topics_interface()->add_subscription(subscription, subscription_callback_group_);
        {
          std::lock_guard<std::mutex> lock(subscriptions_mutex_);
          subscriptions_.emplace(topic_name, subscription);
          type_support_libraries_.emplace(topic_name, std::move(type_support_library));
        }
        RCLCPP_INFO(get_logger(), "Subscribed: %s [%s]", topic_name.c_str(), type_name.c_str());
      } catch (const std::exception & error) {
        RCLCPP_WARN(get_logger(), "Subscribe failed for %s [%s]: %s",
          topic_name.c_str(), type_name.c_str(), error.what());
      }
    }
  }
  void onMessage(const std::string & topic_name, const std::string & type_name,
    const std::shared_ptr<rclcpp::SerializedMessage> & source) {
    received_.fetch_add(1, std::memory_order_relaxed);
    try {
      auto message = std::make_shared<SerializedBagMessage>();
      message->serialized_data = copySerializedData(*source);
      message->time_stamp = now().nanoseconds();
      message->topic_name = topic_name;
      QueueItem item;
      item.message = std::move(message);
      if (!enqueue(std::move(item))) dropped_.fetch_add(1, std::memory_order_relaxed);
    } catch (const std::exception & error) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      RCLCPP_ERROR_THROTTLE(get_logger(), *get_clock(), 5000,
        "Queue copy failed for %s [%s]: %s", topic_name.c_str(), type_name.c_str(), error.what());
    }
  }
  bool enqueue(QueueItem item) {
    {
      std::lock_guard<std::mutex> lock(queue_mutex_);
      if (stopping_.load() || queue_.size() >= queue_capacity_) return false;
      queue_.push_back(std::move(item));
    }
    queue_condition_.notify_one();
    return true;
  }
  void writerLoop() {
    std::unordered_map<std::string, std::string> registered_topics;
    while (true) {
      QueueItem item;
      {
        std::unique_lock<std::mutex> lock(queue_mutex_);
        queue_condition_.wait(lock, [this]() { return stopping_.load() || !queue_.empty(); });
        if (queue_.empty() && stopping_.load()) break;
        item = std::move(queue_.front());
        queue_.pop_front();
      }
      try {
        if (item.is_topic) {
          if (registered_topics.find(item.topic.name) == registered_topics.end()) {
            writer_->create_topic(item.topic);
            registered_topics.emplace(item.topic.name, item.topic.type);
          }
          continue;
        }
        if (!item.message) continue;
        if (registered_topics.find(item.message->topic_name) == registered_topics.end()) {
          dropped_.fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        writer_->write(item.message);
        written_.fetch_add(1, std::memory_order_relaxed);
      } catch (const std::exception & error) {
        writer_errors_.fetch_add(1, std::memory_order_relaxed);
        RCLCPP_ERROR(get_logger(), "Bag writer error: %s", error.what());
      }
    }
  }
  void reportStats() {
    std::size_t depth = 0;
    { std::lock_guard<std::mutex> lock(queue_mutex_); depth = queue_.size(); }
    RCLCPP_INFO(get_logger(), "queue=%zu/%zu received=%llu written=%llu dropped=%llu writer_errors=%llu",
      depth, queue_capacity_,
      static_cast<unsigned long long>(received_.load()),
      static_cast<unsigned long long>(written_.load()),
      static_cast<unsigned long long>(dropped_.load()),
      static_cast<unsigned long long>(writer_errors_.load()));
  }

  std::string output_dir_;
  std::string bag_uri_;
  int discovery_period_ms_{1000};
  int executor_threads_{4};
  rclcpp::CallbackGroup::SharedPtr subscription_callback_group_;
  std::size_t queue_capacity_{20000};
  std::unique_ptr<rosbag2_cpp::writers::SequentialWriter> writer_;
  rclcpp::TimerBase::SharedPtr discovery_timer_;
  rclcpp::TimerBase::SharedPtr stats_timer_;
  std::mutex subscriptions_mutex_;
  std::unordered_map<std::string, rosbag2_transport::GenericSubscription::SharedPtr> subscriptions_;
  std::unordered_map<std::string, std::shared_ptr<rcpputils::SharedLibrary>> type_support_libraries_;
  std::mutex queue_mutex_;
  std::condition_variable queue_condition_;
  std::deque<QueueItem> queue_;
  std::thread writer_thread_;
  std::atomic<bool> stopping_{false};
  std::atomic<uint64_t> received_{0}, written_{0}, dropped_{0}, writer_errors_{0};
};

int main(int argc, char ** argv) {
  rclcpp::init(argc, argv);
  try {
    auto node = std::make_shared<FastRosbagRecorder>();
    rclcpp::executors::MultiThreadedExecutor executor(
      rclcpp::ExecutorOptions(), static_cast<std::size_t>(node->get_parameter("executor_threads").as_int()));
    executor.add_node(node);
    executor.spin();
  } catch (const std::exception & error) {
    RCLCPP_FATAL(rclcpp::get_logger("fast_rosbag_recorder"), "%s", error.what());
    rclcpp::shutdown();
    return 1;
  }
  rclcpp::shutdown();
  return 0;
}
