#pragma once
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <unistd.h>

#include <climits>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <string>

DECLARE_string(log_file_name_prefix);

inline void CustomPrefix(std::ostream &s,
                         const google::LogMessageInfo &l,
                         void *)
{
    s << "["                                   //
      << std::setw(4) << 1900 + l.time.year()  // YY
      << '-'                                   // -
      << std::setw(2) << 1 + l.time.month()    // MM
      << '-'                                   // -
      << std::setw(2) << l.time.day()          // DD
      << 'T'                                   // T
      << std::setw(2) << l.time.hour()         // hh
      << ':'                                   // :
      << std::setw(2) << l.time.min()          // mm
      << ':'                                   // :
      << std::setw(2) << l.time.sec()          // ss
      << '.'                                   // .
      << std::setfill('0') << std::setw(6)     //
      << l.time.usec()                         // usec
      << " " << l.severity[0] << " "
      << "" << l.thread_id << "] "
#ifndef DISABLE_CODE_LINE_IN_LOG
      << "[" << l.filename << ':' << l.line_number << "]";
#else
        ;
#endif
};

/**
 * @brief Sets launch_sv's logging choices as the glog flags' defaults.
 *
 * Call it before the command line and the config file are applied, so that
 * either can still change them: no copy to stderr below FATAL, no buffering,
 * no log file header.
 */
inline void SetGoogleLoggingDefaults()
{
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "stderrthreshold",
        std::to_string(google::GLOG_FATAL).c_str(),
        GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "logbuflevel", "-1", GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "log_file_header", "false", GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
}

/**
 * @brief Starts glog: to stderr only with logtostderr and no log_dir,
 * otherwise to files under log_dir (by default <binary dir>/../logs).
 *
 * The glog flags the command line or config file set stay as set, except
 * logtostderr and logtostdout, which file logging turns off.
 * SetGoogleLoggingDefaults() gives launch_sv's defaults.
 *
 * @param argv The program's arguments; argv[0] names the logs.
 */
inline void InitGoogleLogging(char **argv)
{
    // If `GLOG_logtostderr` is specified then log to `stderr` only .
    //
    // NOTE: This is for cases where disk space needs protection, like when
    // deployed in the cloud.
    if (FLAGS_logtostderr && FLAGS_log_dir.empty())
    {
        FLAGS_alsologtostderr = false;
        FLAGS_logtostdout = false;
    }
    else
    {
        // Log to `stderr` and `GLOG_log_dir/logfiles`.
        //
        // NOTE: If `GLOG_log_dir` is not specified then it will be default to
        // `path/to/LogServer/logs`
        if (FLAGS_log_dir.empty())
        {
            // Get the absolute path of the bin directory
            char bin_path[PATH_MAX - 1];
            memset(bin_path, 0, sizeof(bin_path));
            ssize_t len =
                readlink("/proc/self/exe", bin_path, sizeof(bin_path));
            if (len > 0)
            {
                std::filesystem::path fullPath(
                    std::string(bin_path, static_cast<size_t>(len)));
                std::filesystem::path dir_path =
                    fullPath.parent_path().parent_path();
                FLAGS_log_dir = dir_path.string() + "/logs";
            }
            else
            {
                FLAGS_log_dir = "./logs";
            }
        }

        if (!std::filesystem::exists(FLAGS_log_dir))
        {
            std::error_code ec;
            std::filesystem::create_directories(FLAGS_log_dir, ec);
            if (ec)
            {
                fprintf(stderr,
                        "Warning: failed to create log directory '%s': %s\n",
                        FLAGS_log_dir.c_str(),
                        ec.message().c_str());
            }
        }

        // A log_dir means log files, even with logtostderr or logtostdout:
        // launch_sv names the directory as where its logs are. The other glog
        // flags (minloglevel, stderrthreshold, logbuflevel, log_file_header)
        // keep what the command line or the config file set;
        // SetGoogleLoggingDefaults() gave launch_sv's defaults.
        FLAGS_logtostdout = false;
        FLAGS_logtostderr = false;

        auto log_file_name_prefix = std::getenv("GLOG_log_file_name_prefix");
        FLAGS_log_file_name_prefix = log_file_name_prefix == NULL
                                         ? FLAGS_log_file_name_prefix
                                         : log_file_name_prefix;
        auto log_file_prefix =
            FLAGS_log_dir + "/" + FLAGS_log_file_name_prefix + ".";

        // Configure log destinations.
        google::SetLogDestination(google::INFO,
                                  (log_file_prefix + "INFO.").c_str());
        google::SetLogDestination(google::WARNING,
                                  (log_file_prefix + "WARNING.").c_str());
        google::SetLogDestination(google::ERROR,
                                  (log_file_prefix + "ERROR.").c_str());

        // Configure symlink for logfiles.
        google::SetLogSymlink(google::INFO, FLAGS_log_file_name_prefix.c_str());
        google::SetLogSymlink(google::WARNING,
                              FLAGS_log_file_name_prefix.c_str());
        google::SetLogSymlink(google::ERROR,
                              FLAGS_log_file_name_prefix.c_str());
    }
    google::InitGoogleLogging(argv[0], &CustomPrefix);
}