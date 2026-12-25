// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Workaround for GCC 11 / Ubuntu 22.04 libtsan missing pthread_cond_clockwait.
// Inputs/Outputs: Pre-included in TSan builds to undefine _GLIBCXX_USE_PTHREAD_COND_CLOCKWAIT.
// Ownership: Build configuration header.
// What it does NOT do: Does not affect non-TSan production builds.

#pragma once

#if defined(__has_include)
#if __has_include(<bits/c++config.h>)
#include <bits/c++config.h>
#undef _GLIBCXX_USE_PTHREAD_COND_CLOCKWAIT
#endif
#endif
