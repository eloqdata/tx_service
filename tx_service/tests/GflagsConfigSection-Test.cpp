/**
 *    Copyright (C) 2026 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or  modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *    GNU Affero General Public License or GNU General Public License for more
 *    details.
 *
 *    You should have received a copy of the GNU Affero General Public License
 *    and GNU General Public License V2 along with this program.  If not, see
 *    <http://www.gnu.org/licenses/>.
 *
 */

/**
 * @file
 * @brief The [gflags] section of the config file
 * (DataSubstrate::ApplyGflagsSection): its `name = value` lines set gflags of
 * the process, a flag already set keeps its value, and an unknown name or an
 * invalid value fails initialization.
 */

#include <gflags/gflags.h>
#include <unistd.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>

#include "data_substrate.h"

DEFINE_int32(gflags_section_test_int, 7, "Set only by this test.");
DEFINE_string(gflags_section_test_str, "unset", "Set only by this test.");

namespace
{
/**
 * @brief Writes a config file in the temp directory.
 *
 * @param name File name, unique per test case.
 * @param contents The INI text.
 * @return The file's path.
 */
std::string WriteConfig(const std::string &name, const std::string &contents)
{
    std::filesystem::path path =
        std::filesystem::temp_directory_path() /
        (name + "." + std::to_string(getpid()) + ".ini");
    std::ofstream out(path);
    out << contents;
    return path.string();
}
}  // namespace

TEST_CASE("[gflags] lines set the process's gflags", "[GflagsConfigSection]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    const std::string path =
        WriteConfig("gflags_apply",
                    "[local]\n"
                    "gflags_section_test_int = 99\n"
                    "[gflags]\n"
                    "gflags_section_test_int = 42\n"
                    "gflags_section_test_str = from ini\n");
    CHECK(DataSubstrate::ApplyGflagsSection(path));
    // Only [gflags] is read: the [local] line with the same name is ignored.
    CHECK(FLAGS_gflags_section_test_int == 42);
    CHECK(FLAGS_gflags_section_test_str == "from ini");
    std::filesystem::remove(path);
}

TEST_CASE("A gflag already set keeps its value", "[GflagsConfigSection]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("gflags_section_test_int", "5");
    const std::string path = WriteConfig("gflags_keep",
                                         "[gflags]\n"
                                         "gflags_section_test_int = 42\n"
                                         "gflags_section_test_str = applied\n");
    CHECK(DataSubstrate::ApplyGflagsSection(path));
    CHECK(FLAGS_gflags_section_test_int == 5);
    CHECK(FLAGS_gflags_section_test_str == "applied");
    std::filesystem::remove(path);
}

TEST_CASE("An unknown gflag or an invalid value is refused",
          "[GflagsConfigSection]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    const std::string unknown =
        WriteConfig("gflags_unknown", "[gflags]\nno_such_gflag_anywhere = 1\n");
    CHECK_FALSE(DataSubstrate::ApplyGflagsSection(unknown));
    std::filesystem::remove(unknown);

    const std::string invalid = WriteConfig(
        "gflags_invalid", "[gflags]\ngflags_section_test_int = not-a-number\n");
    CHECK_FALSE(DataSubstrate::ApplyGflagsSection(invalid));
    CHECK(FLAGS_gflags_section_test_int == 7);
    std::filesystem::remove(invalid);

    // No config file: nothing to apply.
    CHECK(DataSubstrate::ApplyGflagsSection(""));
}
