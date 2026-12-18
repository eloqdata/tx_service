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
 * @file config_file_flags.h
 * @brief Sets gflags from a config file, with one rule for every setting.
 *
 * Every setting is a gflag. A config file gives it under the section that
 * fits its meaning, under a key listed in a table (ConfigFileKey); a setting
 * without a natural section, such as a braft or glog flag, sits at the top
 * level of the file under its flag name. A value set on the command line (or
 * by the program before the file is applied) wins over the file, and the file
 * wins over the flag's default. The program then reads every setting from
 * its flag.
 *
 * An empty value leaves its setting as if the file did not give it, as config
 * files have always been read; a key whose table entry says so (an archive
 * path, where empty turns archiving off) takes the empty value. A secret, such
 * as a cloud credential, never becomes a flag's value: brpc's /flags page
 * shows every flag's value. The program reads it with ConfigFileSecret.
 *
 * Kept to gflags and inih so that both Data Substrate and the standalone log
 * server (launch_sv) can use it.
 */
#pragma once

#include <gflags/gflags.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ini.h"

namespace txlog
{
/** @brief One place where a config file may give a gflag. */
struct ConfigFileKey
{
    const char *section;  ///< The section, in lower case.
    const char *key;      ///< The key in the section, in lower case.
    const char *flag;     ///< The gflag the key sets.
    /**
     * Whether an empty value sets the flag empty. Otherwise an empty value
     * leaves the flag as if the key were not given.
     */
    bool empty_is_value{false};
    /**
     * Whether the value is a secret: it never becomes the flag's value, which
     * brpc's /flags page would show; ConfigFileSecret reads it.
     */
    bool secret{false};
};

/**
 * @brief The values of a parsed config file.
 *
 * Section and key names are kept in lower case, as INIReader matches them. A
 * key given twice, or continued on indented lines, keeps every value, joined
 * by a newline after a non-empty one, as INIReader does.
 */
struct ConfigFileValues
{
    /** Values keyed by "<section>=<key>". */
    std::unordered_map<std::string, std::string> values;
    /** The top-level keys, in file order. */
    std::vector<std::string> top_level_keys;
};

namespace detail
{
/**
 * @brief Lower-cases a section or key name.
 * @param name The name as written.
 * @return The name in lower case.
 */
inline std::string LowerName(const char *name)
{
    std::string lower(name);
    std::transform(lower.begin(),
                   lower.end(),
                   lower.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return lower;
}

/**
 * @brief inih callback that records one value.
 *
 * @param user The ConfigFileValues to fill.
 * @param section The value's section; empty at the top level.
 * @param name The value's key.
 * @param value The value.
 * @return 1, so that parsing continues.
 */
inline int CollectConfigFileValue(void *user,
                                  const char *section,
                                  const char *name,
                                  const char *value)
{
    // As INIReader::ValueHandler: a section line without a name, a key
    // without a value, and a newline only after a non-empty value. A value
    // continued on an indented line ("key =" then "    /data") arrives as a
    // second call, and must read "/data", not "\n/data".
    if (name == nullptr)
    {
        return 1;
    }
    if (value == nullptr)
    {
        value = "";
    }
    ConfigFileValues &file = *static_cast<ConfigFileValues *>(user);
    const std::string lower_section = LowerName(section);
    const std::string lower_name = LowerName(name);
    auto [it, inserted] =
        file.values.try_emplace(lower_section + "=" + lower_name, value);
    if (!inserted)
    {
        if (!it->second.empty())
        {
            it->second.append("\n");
        }
        it->second.append(value);
    }
    else if (lower_section.empty())
    {
        file.top_level_keys.push_back(lower_name);
    }
    return 1;
}

}  // namespace detail

/**
 * @brief Reads a boolean config value.
 *
 * Takes what INIReader::GetBoolean took (true/false, yes/no, on/off, 1/0)
 * and what gflags takes (also t/f, y/n), in any case.
 *
 * @param text The value as the file gives it.
 * @param[out] value Receives the boolean.
 * @return false if the text is not a boolean.
 */
inline bool ParseConfigBool(const std::string &text, bool *value)
{
    const std::string lower = detail::LowerName(text.c_str());
    for (const char *yes : {"true", "yes", "on", "1", "t", "y"})
    {
        if (lower == yes)
        {
            *value = true;
            return true;
        }
    }
    for (const char *no : {"false", "no", "off", "0", "f", "n"})
    {
        if (lower == no)
        {
            *value = false;
            return true;
        }
    }
    return false;
}

/**
 * @brief Whether an integer is written with a leading zero, such as 010.
 *
 * Such a value meant two things before: INIReader::GetInteger, which read
 * most config file settings, took 010 as octal 8, while gflags, which reads
 * the command line and read the log group layout settings of a config file,
 * takes it as 10. ParseConfigInteger refuses it, so that no setting changes
 * its meaning silently.
 *
 * @param text The value as written.
 * @return true for a sign, then 0, then another digit.
 */
inline bool HasLeadingZero(const std::string &text)
{
    const size_t digits = !text.empty() && (text[0] == '-' || text[0] == '+');
    return text.size() > digits + 1 && text[digits] == '0' &&
           std::isdigit(static_cast<unsigned char>(text[digits + 1]));
}

/**
 * @brief Reads an integer config value as gflags reads an integer flag.
 *
 * Decimal, or hex after 0x, as on the command line. The whole value must be
 * the number, and it must fit T. A leading zero (010) is refused
 * (HasLeadingZero). launch_sv, AttachLog and Data Substrate all read
 * integers with it.
 *
 * @param text The value as the file gives it.
 * @param[out] value Receives the number.
 * @return false if the text is not such an integer, or does not fit T.
 */
template <typename T>
inline bool ParseConfigInteger(const std::string &text, T *value)
{
    static_assert(std::is_integral_v<T> && !std::is_same_v<T, bool>);
    if (text.empty() || std::isspace(static_cast<unsigned char>(text[0])) ||
        HasLeadingZero(text))
    {
        return false;
    }
    // gflags takes hex only as 0x... with no sign.
    const int base =
        text.size() > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X')
            ? 16
            : 10;
    const char *begin = text.c_str();
    char *end = nullptr;
    errno = 0;
    if constexpr (std::is_signed_v<T>)
    {
        const long long number = std::strtoll(begin, &end, base);
        if (errno != 0 || end != begin + text.size() ||
            number < std::numeric_limits<T>::min() ||
            number > std::numeric_limits<T>::max())
        {
            return false;
        }
        *value = static_cast<T>(number);
    }
    else
    {
        // strtoull takes "-1" as the largest value; a count is never negative.
        if (text[0] == '-')
        {
            return false;
        }
        const unsigned long long number = std::strtoull(begin, &end, base);
        if (errno != 0 || end != begin + text.size() ||
            number > std::numeric_limits<T>::max())
        {
            return false;
        }
        *value = static_cast<T>(number);
    }
    return true;
}

/**
 * @brief Describes an invalid config value.
 *
 * @param where The key, as "[section] key" or "top-level key key".
 * @param value The value as the file gives it.
 * @return The message, with the reason when the value has a leading zero.
 */
inline std::string InvalidConfigValue(const std::string &where,
                                      const std::string &value)
{
    std::string message = where + ": invalid value \"" + value + "\"";
    if (HasLeadingZero(value))
    {
        message +=
            " (an integer with a leading 0 is refused: config files read it "
            "as octal, the command line as decimal; write it without the 0)";
    }
    return message;
}

/**
 * @brief Gives a config file value the text its gflag parses.
 *
 * Booleans and integers are read with ParseConfigBool and
 * ParseConfigInteger and handed to gflags in its own spelling; other values
 * go unchanged, and gflags checks them.
 *
 * @param flag The gflag the value is for.
 * @param value The value as the file gives it.
 * @param[out] text Receives the text for gflags.
 * @return false if the value is not valid for the flag's type.
 */
inline bool ConfigFlagText(const std::string &flag,
                           const std::string &value,
                           std::string *text)
{
    GFLAGS_NAMESPACE::CommandLineFlagInfo info;
    if (!GFLAGS_NAMESPACE::GetCommandLineFlagInfo(flag.c_str(), &info))
    {
        return false;
    }
    auto integer = [&](auto zero)
    {
        decltype(zero) number = zero;
        if (!ParseConfigInteger(value, &number))
        {
            return false;
        }
        *text = std::to_string(number);
        return true;
    };
    if (info.type == "bool")
    {
        bool on = false;
        if (!ParseConfigBool(value, &on))
        {
            return false;
        }
        *text = on ? "true" : "false";
        return true;
    }
    if (info.type == "int32")
    {
        return integer(int32_t{0});
    }
    if (info.type == "uint32")
    {
        return integer(uint32_t{0});
    }
    if (info.type == "int64")
    {
        return integer(int64_t{0});
    }
    if (info.type == "uint64")
    {
        return integer(uint64_t{0});
    }
    *text = value;
    return true;
}

/**
 * @brief Parses config file text.
 *
 * @param text The file's contents.
 * @param[out] file Receives the values.
 * @return An error naming the first bad line; empty on success.
 */
inline std::string ParseConfigText(const std::string &text,
                                   ConfigFileValues *file)
{
    *file = ConfigFileValues{};
    const int line =
        ini_parse_string(text.c_str(), detail::CollectConfigFileValue, file);
    return line == 0 ? "" : "parse error on line " + std::to_string(line);
}

/**
 * @brief Parses a config file.
 *
 * @param path The file; empty means no file, which gives no values.
 * @param[out] file Receives the values.
 * @return An error naming the file and its first bad line; empty on success.
 */
inline std::string ParseConfigFile(const std::string &path,
                                   ConfigFileValues *file)
{
    *file = ConfigFileValues{};
    if (path.empty())
    {
        return "";
    }
    const int line =
        ini_parse(path.c_str(), detail::CollectConfigFileValue, file);
    if (line < 0)
    {
        return "cannot read config file " + path;
    }
    return line == 0 ? ""
                     : "config file " + path + ": parse error on line " +
                           std::to_string(line);
}

/**
 * @brief The name a gflag is defined under.
 *
 * gflags also finds a flag by a name spelled with '-' for '_' (core-number
 * for core_number), so a config key must be compared by the flag it names,
 * not by its spelling.
 *
 * @param name A flag name as written.
 * @return The flag's own name; empty if no gflag has that name.
 */
inline std::string FlagName(const std::string &name)
{
    GFLAGS_NAMESPACE::CommandLineFlagInfo info;
    return GFLAGS_NAMESPACE::GetCommandLineFlagInfo(name.c_str(), &info)
               ? info.name
               : std::string();
}

/**
 * @brief Sets gflags from a parsed config file.
 *
 * Every key the file gives sets its flag, unless the flag was already set
 * when the call began. When several keys set one flag (a setting's old and
 * new place), the earliest of them in keys that the file gives wins. An empty
 * value counts as not given, unless its entry is empty_is_value; a secret
 * entry sets no flag (ConfigFileSecret reads it). A key
 * whose flag this binary does not define (a feature it is built without) is
 * ignored, as such a build has always ignored it. Booleans and integers go
 * through ConfigFlagText: a bool also takes on and off, and an integer with
 * a leading zero is refused. With
 * top_level_flags, every top-level key then names a gflag and sets it the
 * same way; a top-level key for a flag that keys gives a section is refused,
 * so each setting has one place. A top-level key is checked as the flag it
 * names (FlagName), whichever spelling gflags accepted. flagfile, fromenv
 * and tryfromenv, which set further flags inside gflags, and the managed
 * flags are refused at the top level.
 *
 * @param file The parsed file.
 * @param keys Where the file may give each sectioned setting.
 * @param top_level_flags Whether top-level keys set gflags by name; without
 * it they are ignored.
 * @param managed_flags Flags the program sets itself, after the file, so
 * that a value for them would be silently replaced.
 * @return An error naming the key: a top-level key that names no gflag,
 * belongs in a section, sets other flags or names a managed flag, or a value
 * its flag refuses; empty on success. The
 * flags applied before the error keep their values.
 */
inline std::string ApplyConfigFileFlags(
    const ConfigFileValues &file,
    const std::vector<ConfigFileKey> &keys,
    bool top_level_flags,
    const std::vector<std::string> &managed_flags = {})
{
    // The flags set before this call keep their values; read that once,
    // before this call sets any.
    std::unordered_map<std::string, bool> set_before;
    auto was_set_before = [&set_before](const std::string &flag)
    {
        auto it = set_before.find(flag);
        if (it == set_before.end())
        {
            GFLAGS_NAMESPACE::CommandLineFlagInfo info;
            const bool exists =
                GFLAGS_NAMESPACE::GetCommandLineFlagInfo(flag.c_str(), &info);
            it = set_before.try_emplace(flag, exists && !info.is_default).first;
        }
        return it->second;
    };
    for (const ConfigFileKey &entry : keys)
    {
        was_set_before(entry.flag);
    }

    std::unordered_set<std::string> sectioned_flags;
    std::unordered_set<std::string> applied;
    auto apply = [&](const std::string &flag,
                     const std::string &where,
                     const std::string &value) -> std::string
    {
        if (was_set_before(flag) || applied.count(flag) > 0)
        {
            return "";
        }
        std::string text;
        if (!ConfigFlagText(flag, value, &text) ||
            GFLAGS_NAMESPACE::SetCommandLineOption(flag.c_str(), text.c_str())
                .empty())
        {
            return InvalidConfigValue(where, value) + " for --" + flag;
        }
        applied.insert(flag);
        return "";
    };

    for (const ConfigFileKey &entry : keys)
    {
        sectioned_flags.insert(entry.flag);
        auto it =
            file.values.find(std::string(entry.section) + "=" + entry.key);
        GFLAGS_NAMESPACE::CommandLineFlagInfo info;
        if (entry.secret || it == file.values.end() ||
            (it->second.empty() && !entry.empty_is_value) ||
            !GFLAGS_NAMESPACE::GetCommandLineFlagInfo(entry.flag, &info))
        {
            continue;
        }
        const std::string err =
            apply(entry.flag,
                  "[" + std::string(entry.section) + "] " + entry.key,
                  it->second);
        if (!err.empty())
        {
            return err;
        }
    }
    if (!top_level_flags)
    {
        return "";
    }
    for (const std::string &name : file.top_level_keys)
    {
        // Check and set the flag by its own name: gflags also takes a name
        // spelled with '-' for '_', which must not get past these checks.
        const std::string flag = FlagName(name);
        if (flag.empty())
        {
            return "top-level key " + name + " names no gflag";
        }
        // These make gflags set further flags itself, past the check that
        // keeps the command line winning.
        if (flag == "flagfile" || flag == "fromenv" || flag == "tryfromenv")
        {
            return "top-level key " + name +
                   " sets other flags; give it on the command line";
        }
        if (std::find(managed_flags.begin(), managed_flags.end(), flag) !=
            managed_flags.end())
        {
            return "top-level key " + name +
                   " is set by the program itself; leave it out";
        }
        if (sectioned_flags.count(flag) > 0)
        {
            return "top-level key " + name +
                   " belongs in its section; give it there";
        }
        const std::string &value = file.values.at("=" + name);
        if (value.empty())
        {
            continue;
        }
        const std::string err = apply(flag, "top-level key " + name, value);
        if (!err.empty())
        {
            return err;
        }
    }
    return "";
}

/**
 * @brief Reads a secret setting, which ApplyConfigFileFlags leaves out of
 * its flag.
 *
 * @param file The parsed file.
 * @param keys The table given to ApplyConfigFileFlags.
 * @param flag The secret's gflag.
 * @return The flag's value if it is not at its default (set on the command
 * line), else the value of the earliest of the flag's secret keys that the
 * file gives non-empty, else the flag's default.
 */
inline std::string ConfigFileSecret(const ConfigFileValues &file,
                                    const std::vector<ConfigFileKey> &keys,
                                    const std::string &flag)
{
    GFLAGS_NAMESPACE::CommandLineFlagInfo info;
    if (!GFLAGS_NAMESPACE::GetCommandLineFlagInfo(flag.c_str(), &info))
    {
        return "";
    }
    if (!info.is_default)
    {
        return info.current_value;
    }
    for (const ConfigFileKey &entry : keys)
    {
        if (!entry.secret || info.name != entry.flag)
        {
            continue;
        }
        auto it =
            file.values.find(std::string(entry.section) + "=" + entry.key);
        if (it != file.values.end() && !it->second.empty())
        {
            return it->second;
        }
    }
    return info.current_value;
}
}  // namespace txlog
