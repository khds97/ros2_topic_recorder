# ROS 2 Topic Recorder

A standalone, high-performance ROS 2 Foxy recorder written in C++. It discovers topics at runtime and records serialized CDR messages into a standard SQLite3 rosbag2 without decoding or recompressing message payloads.

## Features

- Generic subscriptions: message types do not need to be compiled into this package.
- Periodic discovery of topics that appear after startup, restricted by a configurable topic allowlist by default.
- Bounded in-memory queue separates DDS callbacks from disk I/O.
- Reentrant subscription callback group serviced by a multi-threaded executor.
- Dedicated single writer thread owns the rosbag2 writer (the rosbag2 writer is not accessed concurrently).
- Preserves serialized message payloads; no image decoding or recompression.
- Reports queue depth, received, written, dropped messages, and writer errors.
- Ctrl+C stops discovery, drains the queue, and closes the bag.

## Requirements

- Ubuntu 20.04
- ROS 2 Foxy
- `rosbag2` with SQLite3 storage support

## Build

```bash
mkdir -p ~/ros2_ws/src
cd ~/ros2_ws/src
git clone https://github.com/khds97/ros2_topic_recorder.git
cd ~/ros2_ws
source /opt/ros/foxy/setup.bash
rosdep install --from-paths src --ignore-src -r -y
colcon build --symlink-install --packages-select fast_rosbag_recorder
source install/setup.bash
```

## Record selected topics (default)

```bash
mkdir -p ~/ros2_ws/bags
ros2 run fast_rosbag_recorder recorder_node --ros-args \
  -p output_dir:=/home/ubuntu/ros2_ws/bags \
  -p queue_capacity:=20000
```

By default, the recorder subscribes only to the following topics:

- `/camera/fixed/image_raw/compressed`
- `/camera/rotating/image_raw/compressed`
- `/imu/data_raw`
- `/sensors`
- `/dagger/policy_input`
- `/dagger/policy_action`
- `/dagger/policy_status`

Override the list with the `topics` parameter when needed:

```bash
ros2 run fast_rosbag_recorder recorder_node --ros-args \
  -p 'topics:=[/imu/data_raw,/sensors]'
```

To record every discovered topic, explicitly set `-p "topics:=['*']"`. The recorder creates a timestamped bag directory under `output_dir`. Stop recording with Ctrl+C. Topics are discovered automatically while the node is running.

## Inspect and replay

```bash
ros2 bag info /home/ubuntu/ros2_ws/bags/rosbag2_YYYYMMDD_HHMMSS
ros2 bag play /home/ubuntu/ros2_ws/bags/rosbag2_YYYYMMDD_HHMMSS
```

## Parameters

| Parameter | Default | Description |
|---|---:|---|
| `output_dir` | `/home/ubuntu/ros2_ws/bags` | Parent directory for timestamped bag output |
| `discovery_period_ms` | `1000` | Topic graph discovery interval |
| `queue_capacity` | `20000` | Maximum number of queued topic/message events |
| `executor_threads` | `4` | Number of ROS 2 executor threads (minimum 2) |
| `topics` | Seven project topics | Topic allowlist. Set to `[*]` to record all discovered topics |

## Notes

- The queue is bounded. If storage cannot keep up, newest messages are dropped and the `dropped` counter increases. Increase `queue_capacity` only when sufficient RAM is available.
- The subscription QoS is BEST_EFFORT / VOLATILE. Unusual publisher QoS settings may require adjustment.
- The bag timestamp is the recorder's receive time; original header timestamps remain unchanged inside serialized messages.
- Subscription callbacks can run concurrently; the SQLite writer remains serialized. This reduces callback scheduling contention but does not guarantee that disk I/O is no longer a bottleneck.
- Validate build performance and sustained recording on the target ROS 2 Foxy system before vehicle use.
