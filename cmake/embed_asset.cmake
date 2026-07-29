# Turns a file into a C++ header holding it as a constexpr string_view.
#
# The dashboard has to live inside the binary — DESIGN §2's single-binary point
# means there is no "install the web assets" step, and an artifact that reads
# HTML off disk at runtime is one misplaced file away from serving nothing. The
# source stays a real .html file so it can be edited and reviewed as one.
#
# A raw string literal rather than a byte array: it keeps the generated header
# readable in a diff, and it compiles far faster than 20k comma-separated ints.
# The delimiter is chosen to be one no HTML would contain.

file(READ "${LB_ASSET_IN}" LB_ASSET_CONTENT)

if(LB_ASSET_CONTENT MATCHES "\\)LBASSET\"")
  message(FATAL_ERROR
    "${LB_ASSET_IN} contains the raw-string delimiter )LBASSET\" and would "
    "terminate the literal early. Change the delimiter in embed_asset.cmake.")
endif()

set(LB_ASSET_OUT_CONTENT
"// Generated from ${LB_ASSET_NAME} by cmake/embed_asset.cmake. Do not edit.
#pragma once

#include <string_view>

namespace lb::control {

inline constexpr std::string_view ${LB_ASSET_SYMBOL} = R\"LBASSET(${LB_ASSET_CONTENT})LBASSET\";

}  // namespace lb::control
")

# Only rewrite when the content actually changed, so touching the HTML without
# editing it does not force a rebuild of everything that includes the header.
if(EXISTS "${LB_ASSET_OUT}")
  file(READ "${LB_ASSET_OUT}" LB_ASSET_EXISTING)
  if(LB_ASSET_EXISTING STREQUAL LB_ASSET_OUT_CONTENT)
    return()
  endif()
endif()
file(WRITE "${LB_ASSET_OUT}" "${LB_ASSET_OUT_CONTENT}")
