#include <algorithm>
#include <array>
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
#include <unordered_set>
#include <utility>
#include <vector>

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
  std::size_t queue_index{0};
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
std::shared_ptr<rcutils_uint8_array_t> shareSerializedData(
  const std::shared_ptr<rclcpp::SerializedMessage> & source) {
  const auto & input = source->get_rcl_serialized_message();
  auto * view = new rcutils_uint8_array_t{};
  view->buffer = input.buffer;
  view->buffer_length = input.buffer_length;
  view->buffer_capacity = input.buffer_capacity;
  view->allocator = input.allocator;
  return std::shared_ptr<rcutils_uint8_array_t>(view,
    [source](rcutils_uint8_array_t * value) { delete value; });
}
std::size_t queueIndexForTopic(const std::string & topic_name) {
  if (topic_name.compare(0, 8, "/camera/") == 0) return 0;
  if (topic_name.compare(0, 5, "/imu/") == 0) return 1;
  if (topic_name == "/sensors") return 2;
  return 3;
}
}  // namespace

class FastRosbagRecorder final : public rclcpp::Node {
public:
  FastRosbagRecorder() : Node("fast_rosbag_recorder") {
    output_dir_ = declare_parameter<std::string>("output_dir", "/home/ubuntu/ros2_ws/bags");
    discovery_period_ms_ = declare_parameter<int>("discovery_period_ms", 1000);
    queue_capacity_ = static_cast<std::size_t>(declare_parameter<int>("queue_capacity", 20000));
    executor_threads_ = declare_parameter<int>("executor_threads", 4);
    const auto configured_topics = declare_parameter<std::vector<std::string>>(
      "topics", {
        "/camera/fixed/image_raw/compressed",
        "/camera/rotating/image_raw/compressed",
        "/imu/data_raw",
        "/sensors",
        "/dagger/policy_input",
        "/dagger/policy_action",
        "/dagger/policy_status"
      });
    for (const auto & topic : configured_topics) {
      if (topic == "*") {
        record_all_topics_ = true;
        break;
      }
      if (!topic.empty()) allowed_topics_.insert(topic);
    }
    if (!record_all_topics_ && allowed_topics_.empty()) {
      throw std::runtime_error("topics must contain at least one topic name (or \"*\")");
    }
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
    RCLCPP_INFO(get_logger(), "Recording %s topics to %s (SQLite3, CDR, no compression)",
      record_all_topics_ ? "all discovered" : "allowlisted", bag_uri_.c_str());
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
      if (!record_all_topics_ && allowed_topics_.find(topic_name) == allowed_topics_.end()) continue;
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
    if (topic_name == "/camera/fixed/image_raw/compressed") {
      camera_fixed_received_.fetch_add(1, std::memory_order_relaxed);
    } else if (topic_name == "/camera/rotating/image_raw/compressed") {
      camera_rotating_received_.fetch_add(1, std::memory_order_relaxed);
    }
    try {
      auto message = std::make_shared<SerializedBagMessage>();
      message->serialized_data = shareSerializedData(source);
      message->time_stamp = now().nanoseconds();
      message->topic_name = topic_name;
      QueueItem item;
      item.queue_index = queueIndexForTopic(topic_name);
      item.message = std::move(message);
      if (!enqueue(std::move(item))) dropped_.fetch_add(1, std::memory_order_relaxed);
    } catch (const std::exception & error) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      RCLCPP_ERROR_THROTTLE(get_logger(), *get_clock(), 5000,
        "Queue handoff failed for %s [%s]: %s", topic_name.c_str(), type_name.c_str(), error.what());
    }
  }
  bool enqueue(QueueItem item) {
    {
      std::lock_guard<std::mutex> lock(queue_mutex_);
      if (stopping_.load() || queue_size_ >= queue_capacity_) return false;
      if (item.is_topic) topic_queue_.push_back(std::move(item));
      else message_queues_[std::min(item.queue_index, message_queues_.size() - 1)].push_back(std::move(item));
      ++queue_size_;
    }
    queue_condition_.notify_one();
    return true;
  }
  QueueItem popNextItem() {
    if (!topic_queue_.empty()) {
      QueueItem item = std::move(topic_queue_.front());
      topic_queue_.pop_front();
      --queue_size_;
      return item;
    }
    for (std::size_t offset = 0; offset < message_queues_.size(); ++offset) {
      const auto index = (next_queue_index_ + offset) % message_queues_.size();
      if (!message_queues_[index].empty()) {
        QueueItem item = std::move(message_queues_[index].front());
        message_queues_[index].pop_front();
        next_queue_index_ = (index + 1) % message_queues_.size();
        --queue_size_;
        return item;
      }
    }
    throw std::runtime_error("popNextItem called with empty queues");
  }
  void writerLoop() {
    std::unordered_map<std::string, std::string> registered_topics;
    while (true) {
      QueueItem item;
      {
        std::unique_lock<std::mutex> lock(queue_mutex_);
        queue_condition_.wait(lock, [this]() { return stopping_.load() || queue_size_ > 0; });
        if (queue_size_ == 0 && stopping_.load()) break;
        item = popNextItem();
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
        if (item.message->topic_name == "/camera/fixed/image_raw/compressed") {
          camera_fixed_written_.fetch_add(1, std::memory_order_relaxed);
        } else if (item.message->topic_name == "/camera/rotating/image_raw/compressed") {
          camera_rotating_written_.fetch_add(1, std::memory_order_relaxed);
        }
      } catch (const std::exception & error) {
        writer_errors_.fetch_add(1, std::memory_order_relaxed);
        RCLCPP_ERROR(get_logger(), "Bag writer error: %s", error.what());
      }
    }
  }
  void reportStats() {
    std::array<std::size_t, 4> depths{};
    std::size_t total_depth = 0;
    {
      std::lock_guard<std::mutex> lock(queue_mutex_);
      for (std::size_t i = 0; i < message_queues_.size(); ++i) depths[i] = message_queues_[i].size();
      total_depth = queue_size_;
    }
    RCLCPP_INFO(get_logger(),
      "queues total=%zu/%zu camera=%zu imu=%zu sensors=%zu other=%zu received=%llu written=%llu fixed_rx=%llu fixed_written=%llu rotating_rx=%llu rotating_written=%llu dropped=%llu writer_errors=%llu",
      total_depth, queue_capacity_, depths[0], depths[1], depths[2], depths[3],
      static_cast<unsigned long long>(received_.load()),
      static_cast<unsigned long long>(written_.load()),
      static_cast<unsigned long long>(camera_fixed_received_.load()),
      static_cast<unsigned long long>(camera_fixed_written_.load()),
      static_cast<unsigned long long>(camera_rotating_received_.load()),
      static_cast<unsigned long long>(camera_rotating_written_.load()),
      static_cast<unsigned long long>(dropped_.load()),
      static_cast<unsigned long long>(writer_errors_.load()));
  }

  std::string output_dir_;
  std::string bag_uri_;
  int discovery_period_ms_{1000};
  int executor_threads_{4};
  bool record_all_topics_{false};
  std::unordered_set<std::string> allowed_topics_;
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
  std::deque<QueueItem> topic_queue_;
  std::array<std::deque<QueueItem>, 4> message_queues_;
  std::size_t queue_size_{0};
  std::size_t next_queue_index_{0};
  std::thread writer_thread_;
  std::atomic<bool> stopping_{false};
  std::atomic<uint64_t> received_{0}, written_{0}, dropped_{0}, writer_errors_{0};
  std::atomic<uint64_t> camera_fixed_received_{0}, camera_fixed_written_{0};
  std::atomic<uint64_t> camera_rotating_received_{0}, camera_rotating_written_{0};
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
