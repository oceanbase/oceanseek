/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include "lib/lock/ob_thread_cond.h"
#include "lib/utility/utility.h"

namespace oceanbase
{
namespace observer
{

// A hint to recheck progress, shared by the two local waiters of one load.
// The store and coordinator status locks remain authoritative.
class ObTableLoadMergeEvent
{
public:
  int init() { return cond_.init(common::ObWaitEventIds::TABLE_LOAD_COORDINATOR_COND_WAIT); }

  // Publish status and drop its write lock before taking the condition mutex.
  void notify()
  {
    if (cond_.is_inited()) {
      common::ObThreadCondGuard guard(cond_);
      if (common::OB_SUCCESS == guard.get_ret()) {
        cond_.broadcast();
      }
    }
  }

  template <typename Pending>
  void wait_if(const int64_t timeout_us, Pending pending)
  {
    if (timeout_us <= 0) {
      return; // ObThreadCond treats zero as an unbounded wait.
    }
    if (cond_.is_inited()) {
      common::ObThreadCondGuard guard(cond_);
      if (common::OB_SUCCESS == guard.get_ret()) {
        // Close the gap between the caller's status check and going to sleep.
        if (!pending()) {
          return;
        }
        const int ret = cond_.wait_us(timeout_us);
        if (common::OB_SUCCESS == ret || common::OB_TIMEOUT == ret) {
          return;
        }
      }
    }
    ob_usleep(timeout_us);
  }

private:
  common::ObThreadCond cond_;
};

} // namespace observer
} // namespace oceanbase
