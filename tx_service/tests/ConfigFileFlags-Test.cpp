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
 * keys and top-level flag names set their gflags, the command line wins, a
 * setting's new place wins over its old one, a bool takes on and off, an empty
 * value leaves its setting unset unless its key says otherwise, a secret stays
 * out of its flag, and unknown or misplaced top-level keys and invalid values
 * are refused.
 */

#include <gflags/gflags.h>
#include <unistd.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <utility>
#include <vector>

#include "INIReader.h"
#include "config_file_flags.h"

DEFINE_int32(cff_test_count, 3, "Set only by this test.");
DEFINE_string(cff_test_list, "", "Set only by this test.");
DEFINE_bool(cff_test_switch, false, "Set only by this test.");
DEFINE_bool(cff_test_switch_on, true, "Set only by this test.");
DEFINE_string(cff_test_free, "unset", "Set only by this test.");
DEFINE_string(cff_test_secret, "", "Set only by this test.");
DEFINE_string(cff_test_archive, "unset", "Set only by this test.");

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
    {"local", "archive", "cff_test_archive", /*empty_is_value=*/true},
    {"store",
     "password",
     "cff_test_secret",
     /*empty_is_value=*/false,
     /*secret=*/true},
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

TEST_CASE("An empty value leaves its setting unset", "[ConfigFileFlags]")
{
    // As INIReader::GetString, GetInteger and GetBoolean always read it: an
    // empty value is the default, not an empty string, and not an error.
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(txlog::ApplyConfigFileFlags(Parse("cff_test_free =\n"
                                            "[local]\n"
                                            "cff_test_count =\n"
                                            "switch_alias =\n"),
                                      kKeys,
                                      true)
              .empty());
    CHECK(FLAGS_cff_test_free == "unset");
    CHECK(FLAGS_cff_test_count == 3);
    CHECK_FALSE(FLAGS_cff_test_switch);
    for (const char *flag :
         {"cff_test_free", "cff_test_count", "cff_test_switch"})
    {
        INFO(flag);
        CHECK(GFLAGS_NAMESPACE::GetCommandLineFlagInfoOrDie(flag).is_default);
    }
    // A setting's other place applies when the first one is given empty.
    CHECK(txlog::ApplyConfigFileFlags(Parse("[cluster]\n"
                                            "cff_test_list =\n"
                                            "[local]\n"
                                            "cff_test_list = old\n"),
                                      kKeys,
                                      true)
              .empty());
    CHECK(FLAGS_cff_test_list == "old");
}

TEST_CASE("An empty_is_value key given empty sets its flag empty",
          "[ConfigFileFlags]")
{
    // launch_sv reads an archive path given empty as "archiving off" through
    // the flag no longer being default, so an empty value must set the flag.
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(
        txlog::ApplyConfigFileFlags(Parse("[local]\narchive =\n"), kKeys, true)
            .empty());
    CHECK(FLAGS_cff_test_archive.empty());
    CHECK_FALSE(
        GFLAGS_NAMESPACE::GetCommandLineFlagInfoOrDie("cff_test_archive")
            .is_default);
}

TEST_CASE("A secret never becomes its flag's value", "[ConfigFileFlags]")
{
    // brpc's /flags page shows every flag's value.
    GFLAGS_NAMESPACE::FlagSaver saver;
    txlog::ConfigFileValues file = Parse("[store]\npassword = hunter2\n");
    CHECK(txlog::ApplyConfigFileFlags(file, kKeys, true).empty());
    CHECK(FLAGS_cff_test_secret.empty());
    CHECK(GFLAGS_NAMESPACE::GetCommandLineFlagInfoOrDie("cff_test_secret")
              .is_default);
    CHECK(txlog::ConfigFileSecret(file, kKeys, "cff_test_secret") == "hunter2");
    // Nor at the top level, where it would land in the flag.
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("cff_test_secret = hunter2\n"), kKeys, true)
                    .empty());
    CHECK(FLAGS_cff_test_secret.empty());
    // Given empty, it is not given.
    CHECK(txlog::ConfigFileSecret(
              Parse("[store]\npassword =\n"), kKeys, "cff_test_secret")
              .empty());
    // The command line wins.
    GFLAGS_NAMESPACE::SetCommandLineOption("cff_test_secret", "from-cli");
    CHECK(txlog::ConfigFileSecret(file, kKeys, "cff_test_secret") ==
          "from-cli");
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

TEST_CASE("A top-level key spelled with hyphens is checked as its flag",
          "[ConfigFileFlags]")
{
    // gflags finds cff-test-count as cff_test_count, so every check must
    // use the flag's own name, not the key as written.
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("cff-test-secret = hunter2\n"), kKeys, true)
                    .empty());
    CHECK(FLAGS_cff_test_secret.empty());
    CHECK_FALSE(
        txlog::ApplyConfigFileFlags(Parse("cff-test-count = 1\n"), kKeys, true)
            .empty());
    CHECK(FLAGS_cff_test_count == 3);
    // A flag without a section takes either spelling, and the first one
    // the file gives wins, as for any key given twice.
    CHECK(txlog::ApplyConfigFileFlags(Parse("cff-test-free = first\n"
                                            "cff_test_free = second\n"),
                                      kKeys,
                                      true)
              .empty());
    CHECK(FLAGS_cff_test_free == "first");
    CHECK(txlog::FlagName("cff-test-free") == "cff_test_free");
    CHECK(txlog::FlagName("no-such-gflag-anywhere").empty());
}

TEST_CASE("Integers are read as gflags reads them, without a leading zero",
          "[ConfigFileFlags]")
{
    // Decimal or 0x hex, as on the command line. A leading zero is refused:
    // config files used to read 010 as octal 8, gflags reads 10.
    for (const auto &[text, expected] :
         std::vector<std::pair<std::string, int32_t>>{
             {"10", 10}, {"0x10", 16}, {"0", 0}, {"-7", -7}, {"+7", 7}})
    {
        INFO("value " << text);
        GFLAGS_NAMESPACE::FlagSaver saver;
        CHECK(
            txlog::ApplyConfigFileFlags(
                Parse("[local]\ncff_test_count = " + text + "\n"), kKeys, true)
                .empty());
        CHECK(FLAGS_cff_test_count == expected);
    }
    {
        GFLAGS_NAMESPACE::FlagSaver saver;
        const std::string err = txlog::ApplyConfigFileFlags(
            Parse("[local]\ncff_test_count = 010\n"), kKeys, true);
        CHECK(err.find("leading 0") != std::string::npos);
        CHECK(FLAGS_cff_test_count == 3);
    }
    for (const char *bad : {"010",
                            "08",
                            "-010",
                            "+010",
                            "10s",
                            "4294967296",
                            "",
                            " 1",
                            "0x",
                            "-0x10"})
    {
        INFO("value \"" << bad << "\"");
        int32_t number = 0;
        CHECK_FALSE(txlog::ParseConfigInteger(std::string(bad), &number));
    }
    uint32_t count = 0;
    CHECK_FALSE(txlog::ParseConfigInteger(std::string("-1"), &count));
    CHECK(txlog::ParseConfigInteger(std::string("4294967295"), &count));
    CHECK(count == 4294967295u);
    CHECK(txlog::ParseConfigInteger(std::string("0XfF"), &count));
    CHECK(count == 255u);
}

TEST_CASE("Flags that read further flags are refused at the top level",
          "[ConfigFileFlags]")
{
    // gflags would set the flags they name itself, past the check that keeps
    // the command line winning. A real flag file and environment variable
    // make each of them work if it is not refused.
    const std::string flagfile =
        "/tmp/ConfigFileFlags-Test-" + std::to_string(::getpid()) + ".flags";
    {
        std::ofstream out(flagfile);
        out << "--cff_test_count=9\n";
    }
    ::setenv("FLAGS_cff_test_count", "9", 1);
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("cff_test_count", "5");
    for (const std::string &text :
         {"flagfile = " + flagfile + "\n",
          std::string("fromenv = cff_test_count\n"),
          std::string("tryfromenv = cff_test_count\n")})
    {
        INFO(text);
        CHECK_FALSE(
            txlog::ApplyConfigFileFlags(Parse(text), kKeys, true).empty());
        CHECK(FLAGS_cff_test_count == 5);
    }
    ::unsetenv("FLAGS_cff_test_count");
    std::remove(flagfile.c_str());
}

TEST_CASE("Managed flags are refused at the top level", "[ConfigFileFlags]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    const std::vector<std::string> managed{"cff_test_free"};
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("cff_test_free = x\n"), kKeys, true, managed)
                    .empty());
    CHECK_FALSE(txlog::ApplyConfigFileFlags(
                    Parse("cff-test-free = x\n"), kKeys, true, managed)
                    .empty());
    CHECK(FLAGS_cff_test_free == "unset");
}

TEST_CASE("Values are collected as INIReader collects them",
          "[ConfigFileFlags]")
{
    // A value continued on an indented line after an empty first line must
    // not start with a newline: "\n/data/log_service" is a relative path.
    const std::string text =
        "[local]\n"
        "storage_path =\n"
        "    /data/log_service\n"
        "conf = a\n"
        "    b\n";
    txlog::ConfigFileValues file = Parse(text);
    INIReader reader(text.data(), text.size());
    REQUIRE(reader.ParseError() == 0);
    for (const char *key : {"storage_path", "conf"})
    {
        INFO(key);
        CHECK(file.values.at(std::string("local=") + key) ==
              reader.Get("local", key, "missing"));
    }
    CHECK(file.values.at("local=storage_path") == "/data/log_service");
    CHECK(file.values.at("local=conf") == "a\nb");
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
