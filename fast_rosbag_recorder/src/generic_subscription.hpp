// Foxy-compatible generic subscription, adapted from rosbag2_transport (Apache-2.0).
#ifndef ROSBAG2_TRANSPORT__GENERIC_SUBSCRIPTION_HPP_
#define ROSBAG2_TRANSPORT__GENERIC_SUBSCRIPTION_HPP_
#include <functional>
#include <memory>
#include <string>
#include "rclcpp/any_subscription_callback.hpp"
#include "rclcpp/macros.hpp"
#include "rclcpp/serialization.hpp"
#include "rclcpp/subscription.hpp"
namespace rosbag2_transport {
class GenericSubscription : public rclcpp::SubscriptionBase {
public:
  RCLCPP_SMART_PTR_DEFINITIONS(GenericSubscription)
  GenericSubscription(rclcpp::node_interfaces::NodeBaseInterface *, const rosidl_message_type_support_t &,
    const std::string &, const rclcpp::QoS &, std::function<void(std::shared_ptr<rclcpp::SerializedMessage>)>);
  std::shared_ptr<void> create_message() override;
  std::shared_ptr<rclcpp::SerializedMessage> create_serialized_message() override;
  void handle_message(std::shared_ptr<void> &, const rclcpp::MessageInfo &) override;
  void handle_loaned_message(void *, const rclcpp::MessageInfo &) override;
  void return_message(std::shared_ptr<void> &) override;
  void return_serialized_message(std::shared_ptr<rclcpp::SerializedMessage> &) override;
  const rclcpp::QoS & qos_profile() const;
private:
  RCLCPP_DISABLE_COPY(GenericSubscription)
  std::shared_ptr<rclcpp::SerializedMessage> borrow_serialized_message(size_t);
  std::function<void(std::shared_ptr<rclcpp::SerializedMessage>)> callback_;
  const rclcpp::QoS qos_;
};
}
#endif
