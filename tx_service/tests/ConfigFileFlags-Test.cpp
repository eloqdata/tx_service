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
 * @brief Setting gflags from a config file (config_file_flags.h): sectioned
 * keys and top-level flag names set their gflags, even to an empty value, the
 * command line wins, a setting's new place wins over its old one, a bool
 * takes on and off, and unknown or misplaced top-level keys and invalid
 * values are refused.
 */

#include <gflags/gflags.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "config_file_flags.h"

DEFINE_int32(cff_test_count, 3, "Set only by this test.");
DEFINE_string(cff_test_list, "", "Set only by this test.");
DEFINE_bool(cff_test_switch, false, "Set only by this test.");
DEFINE_bool(cff_test_switch_on, true, "Set only by this test.");
DEFINE_string(cff_test_free, "unset", "Set only by this test.");

namespace
{
/**
 * @brief Parses INI text that must be valid.
 *
 * @param text The file's contents.
 * @return The values.
 */
txlog::ConfigFileValues Parse(const std::string &text)
{
    txlog::ConfigFileValues file;
    REQUIRE(txlog::ParseConfigText(text, &file).empty());
    return file;
}

/** @brief The keys these tests give sections. */
const std::vector<txlog::ConfigFileKey> kKeys{
    {"local", "cff_test_count", "cff_test_count"},
    // The new place first: it wins over the old one.
    {"cluster", "cff_test_list", "cff_test_list"},
    {"local", "cff_test_list", "cff_test_list"},
    {"local", "switch_alias", "cff_test_switch"},
    // A flag this binary does not define: its key is ignored.
    {"local", "cff_test_absent", "cff_test_absent_flag"},
};
}  // namespace

TEST_CASE("Sectioned keys set their gflags", "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    txlog::ConfigFileValues file = Parse(
        "[Local]\n"
        "cff_test_count = 7\n"
        "SWITCH_ALIAS = true\n"
        "cff_test_absent = 1\n"
        "[other]\n"
        "cff_test_list = ignored\n");
    CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
    CHECK(FLAGS_cff_test_count == 7);
    CHECK(FLAGS_cff_test_switch);
    // A key in a section the table does not list is not read.
    CHECK(FLAGS_cff_test_list.empty());
}

TEST_CASE("A bool flag takes every spelling config files use",
          "[ConfigFileFlags]")
{
    // The spellings INIReader::GetBoolean has always read; gflags itself
    // refuses on and off.
    const std::vector<std::pair<std::string, bool>> spellings{{"on", true},
                                                              {"ON", true},
                                                              {"off", false},
                                                              {"Off", false},
                                                              {"true", true},
                                                              {"false", false},
                                                              {"yes", true},
                                                              {"no", false},
                                                              {"1", true},
                                                              {"0", false}};
    for (const auto &[spelling, expected] : spellings)
    {
        // Set the flag whose default is the opposite value, so that each
        // spelling must change it.
        GFLAGS_NAMESPACE::FlagSaver saver;
        const std::string flag =
            expected ? "cff_test_switch" : "cff_test_switch_on";
        INFO("spelling " << spelling);
        CHECK(txlog::ApplyConfigFileFlags(
                  Parse(flag + " = " + spelling + "\n"), {}, true)
                  .empty());
        CHECK((expected ? FLAGS_cff_test_switch : FLAGS_cff_test_switch_on) ==
              expected);
    }
    GFLAGS_NAMESPACE::FlagSaver saver;
    // The same for a key in a section.
    CHECK(txlog::ApplyConfigFileFlags(
              Parse("[local]\nswitch_alias = on\n"), kKeys, true)
              .empty());
    CHECK(FLAGS_cff_test_switch);
    // on and off are spellings of a bool only.
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("[local]\ncff_test_count = on\n"), kKeys, true)
                    .empty());
    CHECK(
        txlog::ApplyConfigFileFlags(Parse("cff_test_free = on\n"), kKeys, true)
            .empty());
    CHECK(FLAGS_cff_test_free == "on");
}

TEST_CASE("The command line wins over the file", "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("cff_test_count", "5");
    txlog::ConfigFileValues file = Parse(
        "cff_test_free = top\n"
        "[local]\n"
        "cff_test_count = 7\n");
    CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
    CHECK(FLAGS_cff_test_count == 5);
    CHECK(FLAGS_cff_test_free == "top");
}

TEST_CASE("A key given empty sets its flag empty", "[ConfigFileFlags]")
{
    // launch_sv reads an archive path given empty as "archiving off" through
    // the flag no longer being default, so an empty value must set the flag.
    GFLAGS_NAMESPACE::FlagSaver saver;
    txlog::ConfigFileValues file = Parse(
        "cff_test_free =\n"
        "[local]\n"
        "cff_test_list =\n");
    CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
    CHECK(FLAGS_cff_test_free.empty());
    CHECK_FALSE(GFLAGS_NAMESPACE::GetCommandLineFlagInfoOrDie("cff_test_free")
                    .is_default);
    CHECK_FALSE(GFLAGS_NAMESPACE::GetCommandLineFlagInfoOrDie("cff_test_list")
                    .is_default);
}

TEST_CASE("A setting's new place wins over its old one", "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    SECTION("Both places")
    {
        txlog::ConfigFileValues file = Parse(
            "[local]\n"
            "cff_test_list = old\n"
            "[cluster]\n"
            "cff_test_list = new\n");
        CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
        CHECK(FLAGS_cff_test_list == "new");
    }
    SECTION("The old place only")
    {
        txlog::ConfigFileValues file = Parse("[local]\ncff_test_list = old\n");
        CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
        CHECK(FLAGS_cff_test_list == "old");
    }
}

TEST_CASE("Top-level keys set gflags by name", "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    txlog::ConfigFileValues file = Parse("cff_test_free = value\n");
    SECTION("When allowed")
    {
        CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
        CHECK(FLAGS_cff_test_free == "value");
    }
    SECTION("Ignored when not allowed")
    {
        CHECK(txlog::ApplyConfigFileFlags(file, kKeys, false).empty());
        CHECK(FLAGS_cff_test_free == "unset");
    }
}

TEST_CASE("Unknown, misplaced and invalid settings are refused",
          "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("no_such_gflag_anywhere = 1\n"), kKeys, true)
                    .empty());
    // A setting with a section is not accepted at the top level.
    CHECK_FALSE(
        txlog::ApplyConfigFileFlags(Parse("cff_test_count = 1\n"), kKeys, true)
            .empty());
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("[local]\ncff_test_count = many\n"), kKeys, true)
                    .empty());
    CHECK(FLAGS_cff_test_count == 3);

    txlog::ConfigFileValues file;
    CHECK_FALSE(txlog::ParseConfigText("[local\nx = 1\n", &file).empty());
    CHECK(txlog::ParseConfigFile("", &file).empty());
    CHECK(file.values.empty());
    CHECK_FALSE(
        txlog::ParseConfigFile("/nonexistent/config/file.ini", &file).empty());
}
