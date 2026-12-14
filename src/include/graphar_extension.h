#pragma once

#include "extension/extension.h"

namespace lbug {
namespace graphar_extension {

class GraphArExtension final : public extension::Extension {
public:
    // Name reported to Ladybug by the extension's `name()` entry point and
    // shown by e.g. `CALL show_loaded_extensions();`. Keep it in sync with
    // the OUTPUT_NAME in CMakeLists.txt (libgraphar.lbug_extension).
    static constexpr char EXTENSION_NAME[] = "GRAPHAR";

public:
    static void load(main::ClientContext* context);
};

} // namespace graphar_extension
} // namespace lbug
