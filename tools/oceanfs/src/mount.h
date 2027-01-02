// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "store.h"

#include <fuse_lowlevel.h>

namespace oceanfs {

const fuse_lowlevel_ops &operations();

} // namespace oceanfs
