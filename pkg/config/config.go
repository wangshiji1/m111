package config

import (
	"os"

	"gopkg.in/yaml.v2"
)

type MaskingRule struct {
	Name        string `yaml:"name"`
	Enabled     bool   `yaml:"enabled"`
	Pattern     string `yaml:"pattern"`
	Replacement string `yaml:"replacement"`
}

type DataMaskingConfig struct {
	Enabled        bool          `yaml:"enabled"`
	MaskCharacter  string        `yaml:"mask_character"`
	PreservePrefix int           `yaml:"preserve_prefix"`
	PreserveSuffix int           `yaml:"preserve_suffix"`
	Rules          []MaskingRule `yaml:"rules"`
}

type SidecarConfig struct {
	LogPaths             []string         `yaml:"log_paths"`
	CollectorAddr        string           `yaml:"collector_addr"`
	ServiceName          string           `yaml:"service_name"`
	BatchSize            int              `yaml:"batch_size"`
	FlushInterval        int              `yaml:"flush_interval"`
	MaxMessageSize       int              `yaml:"max_message_size"`
	MaxRetries           int              `yaml:"max_retries"`
	InitialBackoffMs     int              `yaml:"initial_backoff_ms"`
	MaxBackoffMs         int              `yaml:"max_backoff_ms"`
	KeepaliveTimeSec     int              `yaml:"keepalive_time_sec"`
	KeepaliveTimeoutSec  int              `yaml:"keepalive_timeout_sec"`
	ChannelBufferSize    int              `yaml:"channel_buffer_size"`
	DataMasking          DataMaskingConfig `yaml:"data_masking"`
}

type CollectorConfig struct {
	GRPCPort              int    `yaml:"grpc_port"`
	StorageAddr           string `yaml:"storage_addr"`
	BatchSize             int    `yaml:"batch_size"`
	FlushInterval         int    `yaml:"flush_interval"`
	MaxConcurrentStreams  int    `yaml:"max_concurrent_streams"`
	MaxMessageSize        int    `yaml:"max_message_size"`
	InitialWindowSize     int32  `yaml:"initial_window_size"`
	InitialConnWindowSize int32  `yaml:"initial_conn_window_size"`
	MaxConnectionIdleSec  int    `yaml:"max_connection_idle_sec"`
	MaxConnectionAgeSec   int    `yaml:"max_connection_age_sec"`
	HTTPClientPoolSize    int    `yaml:"http_client_pool_size"`
	HTTPClientTimeoutSec  int    `yaml:"http_client_timeout_sec"`
}

type ClickHouseConfig struct {
	Addr               string `yaml:"addr"`
	Database           string `yaml:"database"`
	Username           string `yaml:"username"`
	Password           string `yaml:"password"`
	MaxOpenConns       int    `yaml:"max_open_conns"`
	MaxIdleConns       int    `yaml:"max_idle_conns"`
	ConnMaxLifetimeSec int    `yaml:"conn_max_lifetime_sec"`
	ConnMaxIdleTimeSec int    `yaml:"conn_max_idle_time_sec"`
	DialTimeoutSec     int    `yaml:"dial_timeout_sec"`
	ReadTimeoutSec     int    `yaml:"read_timeout_sec"`
	WriteTimeoutSec    int    `yaml:"write_timeout_sec"`
}

type SlowQueryConfig struct {
	Enabled             bool   `yaml:"enabled"`
	ThresholdMs         int64  `yaml:"threshold_ms"`
	WebhookURL          string `yaml:"webhook_url"`
	WebhookTimeoutMs    int    `yaml:"webhook_timeout_ms"`
	CooldownSec         int    `yaml:"cooldown_sec"`
	MaxAlertsPerMinute  int    `yaml:"max_alerts_per_minute"`
	IncludeQueryDetails bool   `yaml:"include_query_details"`
}

type StorageConfig struct {
	ClickHouse     ClickHouseConfig `yaml:"clickhouse"`
	RESTPort       int              `yaml:"rest_port"`
	MaxQueryRows   int              `yaml:"max_query_rows"`
	QueryTimeoutSec int             `yaml:"query_timeout_sec"`
	SlowQuery      SlowQueryConfig  `yaml:"slow_query"`
}

type Config struct {
	Sidecar   SidecarConfig   `yaml:"sidecar"`
	Collector CollectorConfig `yaml:"collector"`
	Storage   StorageConfig   `yaml:"storage"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	setDefaults(&cfg)
	return &cfg, nil
}

func setDefaults(cfg *Config) {
	if cfg.Sidecar.BatchSize == 0 {
		cfg.Sidecar.BatchSize = 100
	}
	if cfg.Sidecar.FlushInterval == 0 {
		cfg.Sidecar.FlushInterval = 1
	}
	if cfg.Sidecar.MaxMessageSize == 0 {
		cfg.Sidecar.MaxMessageSize = 4 * 1024 * 1024
	}
	if cfg.Sidecar.MaxRetries == 0 {
		cfg.Sidecar.MaxRetries = 3
	}
	if cfg.Sidecar.InitialBackoffMs == 0 {
		cfg.Sidecar.InitialBackoffMs = 100
	}
	if cfg.Sidecar.MaxBackoffMs == 0 {
		cfg.Sidecar.MaxBackoffMs = 5000
	}
	if cfg.Sidecar.KeepaliveTimeSec == 0 {
		cfg.Sidecar.KeepaliveTimeSec = 60
	}
	if cfg.Sidecar.KeepaliveTimeoutSec == 0 {
		cfg.Sidecar.KeepaliveTimeoutSec = 20
	}
	if cfg.Sidecar.ChannelBufferSize == 0 {
		cfg.Sidecar.ChannelBufferSize = 10000
	}
	if cfg.Sidecar.DataMasking.MaskCharacter == "" {
		cfg.Sidecar.DataMasking.MaskCharacter = "*"
	}
	if cfg.Sidecar.DataMasking.PreservePrefix == 0 {
		cfg.Sidecar.DataMasking.PreservePrefix = 3
	}
	if cfg.Sidecar.DataMasking.PreserveSuffix == 0 {
		cfg.Sidecar.DataMasking.PreserveSuffix = 4
	}

	if cfg.Collector.BatchSize == 0 {
		cfg.Collector.BatchSize = 500
	}
	if cfg.Collector.FlushInterval == 0 {
		cfg.Collector.FlushInterval = 1
	}
	if cfg.Collector.MaxConcurrentStreams == 0 {
		cfg.Collector.MaxConcurrentStreams = 100
	}
	if cfg.Collector.MaxMessageSize == 0 {
		cfg.Collector.MaxMessageSize = 16 * 1024 * 1024
	}
	if cfg.Collector.InitialWindowSize == 0 {
		cfg.Collector.InitialWindowSize = 1024 * 1024
	}
	if cfg.Collector.InitialConnWindowSize == 0 {
		cfg.Collector.InitialConnWindowSize = 2 * 1024 * 1024
	}
	if cfg.Collector.MaxConnectionIdleSec == 0 {
		cfg.Collector.MaxConnectionIdleSec = 300
	}
	if cfg.Collector.MaxConnectionAgeSec == 0 {
		cfg.Collector.MaxConnectionAgeSec = 7200
	}
	if cfg.Collector.HTTPClientPoolSize == 0 {
		cfg.Collector.HTTPClientPoolSize = 20
	}
	if cfg.Collector.HTTPClientTimeoutSec == 0 {
		cfg.Collector.HTTPClientTimeoutSec = 30
	}

	if cfg.Storage.ClickHouse.MaxOpenConns == 0 {
		cfg.Storage.ClickHouse.MaxOpenConns = 50
	}
	if cfg.Storage.ClickHouse.MaxIdleConns == 0 {
		cfg.Storage.ClickHouse.MaxIdleConns = 10
	}
	if cfg.Storage.ClickHouse.ConnMaxLifetimeSec == 0 {
		cfg.Storage.ClickHouse.ConnMaxLifetimeSec = 3600
	}
	if cfg.Storage.ClickHouse.ConnMaxIdleTimeSec == 0 {
		cfg.Storage.ClickHouse.ConnMaxIdleTimeSec = 600
	}
	if cfg.Storage.ClickHouse.DialTimeoutSec == 0 {
		cfg.Storage.ClickHouse.DialTimeoutSec = 5
	}
	if cfg.Storage.ClickHouse.ReadTimeoutSec == 0 {
		cfg.Storage.ClickHouse.ReadTimeoutSec = 30
	}
	if cfg.Storage.ClickHouse.WriteTimeoutSec == 0 {
		cfg.Storage.ClickHouse.WriteTimeoutSec = 30
	}

	if cfg.Storage.MaxQueryRows == 0 {
		cfg.Storage.MaxQueryRows = 10000
	}
	if cfg.Storage.QueryTimeoutSec == 0 {
		cfg.Storage.QueryTimeoutSec = 60
	}
	if cfg.Storage.SlowQuery.ThresholdMs == 0 {
		cfg.Storage.SlowQuery.ThresholdMs = 2000
	}
	if cfg.Storage.SlowQuery.WebhookTimeoutMs == 0 {
		cfg.Storage.SlowQuery.WebhookTimeoutMs = 5000
	}
	if cfg.Storage.SlowQuery.CooldownSec == 0 {
		cfg.Storage.SlowQuery.CooldownSec = 60
	}
	if cfg.Storage.SlowQuery.MaxAlertsPerMinute == 0 {
		cfg.Storage.SlowQuery.MaxAlertsPerMinute = 10
	}
}
