#include "generic_subscription.hpp"
#include <utility>
namespace {
rcl_subscription_options_t make_subscription_options(const rclcpp::QoS & qos) {
  auto options = rcl_subscription_get_default_options();
  options.qos = qos.get_rmw_qos_profile();
  return options;
}
}
namespace rosbag2_transport {
GenericSubscription::GenericSubscription(rclcpp::node_interfaces::NodeBaseInterface * node_base,
  const rosidl_message_type_support_t & ts, const std::string & topic_name, const rclcpp::QoS & qos,
  std::function<void(std::shared_ptr<rclcpp::SerializedMessage>)> callback)
: SubscriptionBase(node_base, ts, topic_name, make_subscription_options(qos), true),
  callback_(std::move(callback)), qos_(qos) {}
std::shared_ptr<void> GenericSubscription::create_message() { return create_serialized_message(); }
std::shared_ptr<rclcpp::SerializedMessage> GenericSubscription::create_serialized_message() {
  return borrow_serialized_message(0);
}
void GenericSubscription::handle_message(std::shared_ptr<void> & msg, const rclcpp::MessageInfo & info) {
  (void)info; callback_(std::static_pointer_cast<rclcpp::SerializedMessage>(msg));
}
void GenericSubscription::handle_loaned_message(void * msg, const rclcpp::MessageInfo & info) {
  (void)msg; (void)info;
}
void GenericSubscription::return_message(std::shared_ptr<void> & msg) {
  auto serialized = std::static_pointer_cast<rclcpp::SerializedMessage>(msg);
  return_serialized_message(serialized);
}
void GenericSubscription::return_serialized_message(std::shared_ptr<rclcpp::SerializedMessage> & msg) {
  msg.reset();
}
const rclcpp::QoS & GenericSubscription::qos_profile() const { return qos_; }
std::shared_ptr<rclcpp::SerializedMessage> GenericSubscription::borrow_serialized_message(size_t capacity) {
  return std::make_shared<rclcpp::SerializedMessage>(capacity);
}
}
