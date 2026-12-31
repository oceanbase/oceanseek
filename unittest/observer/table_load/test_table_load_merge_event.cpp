/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include <atomic>
#include <chrono>
#include <future>
#include <gtest/gtest.h>
#include "observer/table_load/ob_table_load_index_long_wait.h"
#include "observer/table_load/ob_table_load_merge_event.h"

namespace oceanbase
{
namespace observer
{
using namespace std::chrono;

TEST(TestTableLoadMergeEvent, remote_backoff_is_unchanged)
{
  ObTableLoadIndexLongWait backoff(10000, 1000000);
  for (int delay : {10000, 20000, 40000, 80000, 160000, 320000, 640000, 1000000, 1000000}) {
    EXPECT_EQ(delay, backoff.next_wait_us());
  }
}

TEST(TestTableLoadMergeEvent, completion_before_wait)
{
  ObTableLoadMergeEvent event;
  ASSERT_EQ(common::OB_SUCCESS, event.init());
  event.notify();
  // The status changed after the outer check but before the wait.
  auto done = std::async(std::launch::async, [&] {
    event.wait_if(3000000, [] { return false; });
  });
  EXPECT_EQ(std::future_status::ready, done.wait_for(seconds(1)));
  done.get();
}

TEST(TestTableLoadMergeEvent, both_stages_recheck_after_broadcast)
{
  ObTableLoadMergeEvent event;
  ASSERT_EQ(common::OB_SUCCESS, event.init());
  std::atomic<bool> merged{false};
  std::promise<void> first, second;
  auto waiter = [&](std::promise<void> &entered) {
    bool announced = false;
    const auto deadline = steady_clock::now() + seconds(3);
    while (!merged.load() && steady_clock::now() < deadline) {
      event.wait_if(3000000, [&] {
        if (!announced) {
          entered.set_value();
          announced = true;
        }
        return !merged.load();
      });
    }
    return merged.load();
  };
  auto a = std::async(std::launch::async, waiter, std::ref(first));
  auto b = std::async(std::launch::async, waiter, std::ref(second));
  ASSERT_EQ(std::future_status::ready, first.get_future().wait_for(seconds(1)));
  ASSERT_EQ(std::future_status::ready, second.get_future().wait_for(seconds(1)));
  merged.store(true);
  event.notify();
  EXPECT_EQ(std::future_status::ready, a.wait_for(seconds(1)));
  EXPECT_EQ(std::future_status::ready, b.wait_for(seconds(1)));
  EXPECT_TRUE(a.get());
  EXPECT_TRUE(b.get());
}

TEST(TestTableLoadMergeEvent, unrelated_wakeup_then_failure)
{
  ObTableLoadMergeEvent event;
  ASSERT_EQ(common::OB_SUCCESS, event.init());
  for (int failure : {common::OB_CANCELED, common::OB_ERR_UNEXPECTED}) {
    std::atomic<int> result{common::OB_SUCCESS};
    std::promise<void> entered, rechecked;
    auto waiter = std::async(std::launch::async, [&] {
      int checks = 0;
      const auto deadline = steady_clock::now() + seconds(3);
      while (common::OB_SUCCESS == result.load() && steady_clock::now() < deadline) {
        event.wait_if(3000000, [&] {
          if (++checks == 1) {
            entered.set_value();
          } else if (checks == 2) {
            rechecked.set_value();
          }
          return common::OB_SUCCESS == result.load();
        });
      }
      return result.load();
    });
    ASSERT_EQ(std::future_status::ready, entered.get_future().wait_for(seconds(1)));
    event.notify(); // The other stage finished. This waiter must still check its own state.
    ASSERT_EQ(std::future_status::ready, rechecked.get_future().wait_for(seconds(1)));
    result.store(failure);
    event.notify();
    EXPECT_EQ(std::future_status::ready, waiter.wait_for(seconds(1)));
    EXPECT_EQ(failure, waiter.get());
  }
}

TEST(TestTableLoadMergeEvent, timeout_and_unavailable_event)
{
  ObTableLoadMergeEvent event;
  const auto start = steady_clock::now();
  event.wait_if(10000, [] { return true; });
  EXPECT_GE(steady_clock::now() - start, milliseconds(5));
  ASSERT_EQ(common::OB_SUCCESS, event.init());
  const auto before = steady_clock::now();
  event.wait_if(10000, [] { return true; });
  EXPECT_GE(steady_clock::now() - before, milliseconds(5));
}

} // namespace observer
} // namespace oceanbase

int main(int argc, char **argv)
{
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
