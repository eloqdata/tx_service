#include "INIReader.h"
#include "data_substrate.h"
#include "gflags/gflags.h"
#include "glog/logging.h"
#include "metrics.h"
#include "metrics_registry_impl.h"
#include "store/data_store_handler.h"
#include "tx_service_metrics.h"

#if (WITH_LOG_SERVICE)
#include "log_service_metrics.h"
#endif
#ifdef ELOQ_MODULE_ELOQSQL
#include "mysql_metrics.h"
#endif
#ifdef ELOQ_MODULE_ELOQKV
#include "redis_metrics.h"
#endif

DEFINE_bool(enable_metrics, false, "Enable metrics");
DEFINE_string(metrics_port, "18081", "Metrics port");
DEFINE_bool(enable_memory_usage, true, "Collect memory usage metrics");
DEFINE_uint32(collect_memory_usage_round,
              10000,
              "Collect memory usage every this many rounds");
DEFINE_bool(enable_cache_hit_rate, true, "Collect cache hit rate metrics");
DEFINE_bool(enable_tx_metrics, true, "Collect transaction metrics");
DEFINE_uint32(collect_tx_duration_round,
              100,
              "Collect transaction duration every this many rounds");
DEFINE_bool(enable_busy_round_metrics, true, "Collect busy round metrics");
DEFINE_uint32(busy_round_threshold,
              10,
              "Busy round count from which busy round metrics are collected");
DEFINE_bool(enable_remote_request_metrics,
            true,
            "Collect remote request metrics; unset, it follows "
            "enable_tx_metrics");
DEFINE_bool(enable_kv_metrics, true, "Collect data store metrics");
DEFINE_bool(enable_eloqstore_metrics, true, "Collect EloqStore metrics");
DEFINE_bool(enable_log_service_metrics, true, "Collect log service metrics");
DEFINE_bool(enable_standby_metrics, true, "Collect standby metrics");
DEFINE_uint32(collect_standby_metrics_round,
              10000,
              "Collect standby metrics every this many rounds");
DEFINE_bool(enable_mysql_tx_metrics, true, "Collect MySQL transaction metrics");
DEFINE_bool(enable_mysql_dml_metrics, true, "Collect MySQL DML metrics");

bool DataSubstrate::InitializeMetrics()
{
    /* Parse metrics config */
    metrics::enable_metrics = FLAGS_enable_metrics;
    DLOG(INFO) << "enable_metrics: "
               << (metrics::enable_metrics ? "ON" : "OFF");
    if (metrics::enable_metrics)
    {
        LOG(INFO) << "metrics_port: " << FLAGS_metrics_port;

        // global metrics
        metrics::enable_memory_usage = FLAGS_enable_memory_usage;
        LOG(INFO) << "enable_memory_usage: "
                  << (metrics::enable_memory_usage ? "ON" : "OFF");
        if (metrics::enable_memory_usage)
        {
            metrics::collect_memory_usage_round =
                FLAGS_collect_memory_usage_round;
            LOG(INFO) << "collect memory usage every "
                      << metrics::collect_memory_usage_round << " round(s)";
        }

        metrics::enable_cache_hit_rate = FLAGS_enable_cache_hit_rate;
        LOG(INFO) << "enable_cache_hit_rate: "
                  << (metrics::enable_cache_hit_rate ? "ON" : "OFF");

        // tx metrics
        metrics::enable_tx_metrics = FLAGS_enable_tx_metrics;
        LOG(INFO) << "enable_tx_metrics: "
                  << (metrics::enable_tx_metrics ? "ON" : "OFF");
        if (metrics::enable_tx_metrics)
        {
            metrics::collect_tx_duration_round =
                FLAGS_collect_tx_duration_round;
            LOG(INFO) << "collect tx duration every "
                      << metrics::collect_tx_duration_round << " round(s)";
        }

        // busy round metrics
        metrics::enable_busy_round_metrics = FLAGS_enable_busy_round_metrics;
        LOG(INFO) << "enable_busy_round_metrics: "
                  << (metrics::enable_busy_round_metrics ? "ON" : "OFF");
        if (metrics::enable_busy_round_metrics)
        {
            metrics::busy_round_threshold = FLAGS_busy_round_threshold;
            LOG(INFO) << "collect busy round metrics when reaching the "
                         "busy round "
                         "threshold "
                      << metrics::busy_round_threshold;
        }

        // remote request metrics
        metrics::enable_remote_request_metrics =
            CheckCommandLineFlagIsDefault("enable_remote_request_metrics")
                ? metrics::enable_tx_metrics
                : FLAGS_enable_remote_request_metrics;
        LOG(INFO) << "enable_remote_request_metrics: "
                  << (metrics::enable_remote_request_metrics ? "ON" : "OFF");
        if (core_config_.enable_data_store)
        {
            metrics::enable_kv_metrics = FLAGS_enable_kv_metrics;
            LOG(INFO) << "enable_kv_metrics: "
                      << (metrics::enable_kv_metrics ? "ON" : "OFF");

            metrics::enable_eloqstore_metrics = FLAGS_enable_eloqstore_metrics;
            LOG(INFO) << "enable_eloqstore_metrics: "
                      << (metrics::enable_eloqstore_metrics ? "ON" : "OFF");
        }

#if (WITH_LOG_SERVICE)
        if (core_config_.enable_wal)
        {
            // log_service metrics
            metrics::enable_log_service_metrics =
                FLAGS_enable_log_service_metrics;
            LOG(INFO) << "enable_log_service_metrics: "
                      << (metrics::enable_log_service_metrics ? "ON" : "OFF");
        }
#endif

        // failed forward msgs metrics
        metrics::enable_standby_metrics = FLAGS_enable_standby_metrics;
        LOG(INFO) << "enable standby metrics: "
                  << (metrics::enable_standby_metrics ? "ON" : "OFF");
        if (metrics::enable_standby_metrics)
        {
            metrics::collect_standby_metrics_round =
                FLAGS_collect_standby_metrics_round;
            LOG(INFO) << "collect standby metrics every "
                      << metrics::collect_standby_metrics_round << " round(s)";
        }
#ifdef ELOQ_MODULE_ELOQSQL
        metrics::enable_mysql_tx_metrics = FLAGS_enable_mysql_tx_metrics;
        metrics::enable_mysql_dml_metrics = FLAGS_enable_mysql_dml_metrics;
#endif
        setenv("ELOQ_METRICS_PORT", FLAGS_metrics_port.c_str(), false);
        eloq_metrics_app::MetricsRegistryImpl::MetricsRegistryResult
            metrics_registry_result =
                eloq_metrics_app::MetricsRegistryImpl::GetRegistry();

        if (metrics_registry_result.not_ok_ != nullptr)
        {
            LOG(ERROR)
                << "!!!!!!!! Failed to initialize MetricsRegristry !!!!!!!!";
            return false;
        }

        metrics_registry_ = metrics_registry_result.metrics_registry_;

#ifdef ELOQ_MODULE_ELOQSQL
        metrics::CommonLabels mysql_common_labels{};
        mysql_common_labels["node_ip"] = network_config_.local_ip;
        mysql_common_labels["node_port"] =
            std::to_string(network_config_.local_port);
        metrics::register_mysql_metrics(metrics_registry_.get(),
                                        mysql_common_labels);
#endif

#ifdef ELOQ_MODULE_ELOQKV
        metrics::CommonLabels redis_common_labels{};
        redis_common_labels["node_ip"] = network_config_.local_ip;
        redis_common_labels["node_port"] =
            std::to_string(network_config_.local_port);
        redis_common_labels["node_id"] =
            std::to_string(network_config_.node_id);
        metrics::register_redis_metrics(metrics_registry_.get(),
                                        redis_common_labels,
                                        core_config_.core_num);
        metrics::redis_meter->Collect(metrics::NAME_MAX_CONNECTION,
                                      core_config_.maxclients);
#endif
        tx_service_common_labels_["node_ip"] = network_config_.local_ip;
        tx_service_common_labels_["node_port"] =
            std::to_string(network_config_.local_port);
        tx_service_common_labels_["node_id"] =
            std::to_string(network_config_.node_id);
    }

    return true;
}

bool DataSubstrate::RegisterKvStoreMetrics()
{
    if (!metrics::enable_metrics || metrics_registry_ == nullptr)
    {
        return true;  // Metrics not enabled or registry not initialized
    }

    if (core_config_.enable_data_store && store_hd_ != nullptr)
    {
        metrics::CommonLabels kv_common_common_labels{};
        kv_common_common_labels["node_ip"] = network_config_.local_ip;
        kv_common_common_labels["node_port"] =
            std::to_string(network_config_.local_port);
        store_hd_->RegisterKvMetrics(metrics_registry_.get(),
                                     kv_common_common_labels);
    }

    return true;
}
