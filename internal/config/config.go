package config

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv          string
	BuildVersion    string
	OTELServiceName string

	HTTPPort    int
	MetricsPort int

	ValkeyAddr         string
	ValkeyPassword     string
	ValkeyDialTimeout  time.Duration
	ValkeyReadTimeout  time.Duration
	ValkeyWriteTimeout time.Duration

	ValkeyPoolSize       int
	ValkeyStreamPoolSize int

	TicketTTL            time.Duration
	TicketMintRateMax    int
	TicketMintRateWindow time.Duration

	StreamRetentionWindow time.Duration
	StreamKeyTTL          time.Duration

	ConnectionCapPerUser int

	HeartbeatInterval time.Duration

	RoutingConfigPath string

	CallerIdentityCheck bool

	InternalCallerRoles []string
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	var parseErr error
	record := func(err error) {
		if err != nil && parseErr == nil {
			parseErr = err
		}
	}
	envInt := func(key string, fallback int) int {
		v, err := getEnvInt(key, fallback)
		record(err)
		return v
	}
	envBool := func(key string, fallback bool) bool {
		v, err := getEnvBool(key, fallback)
		record(err)
		return v
	}
	envDuration := func(key string, fallback time.Duration) time.Duration {
		v, err := getEnvDuration(key, fallback)
		record(err)
		return v
	}

	envRoles := func(key string, fallback []string) []string {
		v, err := getEnvRoles(key, fallback)
		record(err)
		return v
	}

	cfg := &Config{
		AppEnv:          getEnvOrDefault("APP_ENV", "dev"),
		BuildVersion:    getEnvOrDefault("BUILD_VERSION", "dev"),
		OTELServiceName: getEnvOrDefault("OTEL_SERVICE_NAME", "workflow-stream-gateway"),

		HTTPPort:    envInt("HTTP_PORT", 8080),
		MetricsPort: envInt("METRICS_PORT", 9090),

		RoutingConfigPath: getEnvOrDefault("ROUTING_CONFIG_PATH", "config/routing.yaml"),

		CallerIdentityCheck: envBool("CALLER_IDENTITY_CHECK", true),

		InternalCallerRoles: envRoles("INTERNAL_CALLER_ROLES", []string{"iam-system", "llm-system"}),

		ValkeyAddr:         getEnvOrDefault("VALKEY_ADDR", "localhost:6379"),
		ValkeyPassword:     getEnvOrDefault("VALKEY_PASSWORD", ""),
		ValkeyDialTimeout:  envDuration("VALKEY_DIAL_TIMEOUT", 2*time.Second),
		ValkeyReadTimeout:  envDuration("VALKEY_READ_TIMEOUT", 1*time.Second),
		ValkeyWriteTimeout: envDuration("VALKEY_WRITE_TIMEOUT", 1*time.Second),

		ValkeyPoolSize:       envInt("VALKEY_POOL_SIZE", 20),
		ValkeyStreamPoolSize: envInt("VALKEY_STREAM_POOL_SIZE", 1000),

		TicketTTL:            envDuration("TICKET_TTL", 60*time.Second),
		TicketMintRateMax:    envInt("TICKET_MINT_RATE_MAX", 10),
		TicketMintRateWindow: envDuration("TICKET_MINT_RATE_WINDOW", 60*time.Second),

		StreamRetentionWindow: envDuration("STREAM_RETENTION_WINDOW", 10*time.Minute),
		StreamKeyTTL:          envDuration("STREAM_KEY_TTL", 15*time.Minute),

		ConnectionCapPerUser: envInt("CONNECTION_CAP_PER_USER", 5),

		HeartbeatInterval: envDuration("HEARTBEAT_INTERVAL", 15*time.Second),
	}

	if parseErr != nil {
		return nil, parseErr
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

var appEnvs = []string{"local", "dev", "test", "staging", "prod"}

var meshlessAppEnvs = []string{"local", "dev", "test"}

func (c *Config) validate() error {
	if !slices.Contains(appEnvs, c.AppEnv) {
		return fmt.Errorf("APP_ENV must be one of %s", strings.Join(appEnvs, ", "))
	}
	if !c.CallerIdentityCheck && !slices.Contains(meshlessAppEnvs, c.AppEnv) {
		return fmt.Errorf("CALLER_IDENTITY_CHECK may be false only when APP_ENV is one of %s", strings.Join(meshlessAppEnvs, ", "))
	}
	if c.HTTPPort < 1 || c.HTTPPort > 65535 {
		return fmt.Errorf("HTTP_PORT must be in [1, 65535]")
	}
	if c.MetricsPort < 1 || c.MetricsPort > 65535 {
		return fmt.Errorf("METRICS_PORT must be in [1, 65535]")
	}
	if c.TicketTTL <= 0 {
		return fmt.Errorf("TICKET_TTL must be > 0")
	}
	if c.TicketMintRateMax <= 0 {
		return fmt.Errorf("TICKET_MINT_RATE_MAX must be > 0")
	}
	if c.TicketMintRateWindow <= 0 {
		return fmt.Errorf("TICKET_MINT_RATE_WINDOW must be > 0")
	}
	if c.StreamRetentionWindow <= 0 {
		return fmt.Errorf("STREAM_RETENTION_WINDOW must be > 0")
	}
	if c.StreamKeyTTL <= c.StreamRetentionWindow {
		return fmt.Errorf("STREAM_KEY_TTL must be > STREAM_RETENTION_WINDOW")
	}
	if c.ConnectionCapPerUser <= 0 {
		return fmt.Errorf("CONNECTION_CAP_PER_USER must be > 0")
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("HEARTBEAT_INTERVAL must be > 0")
	}
	if c.ValkeyPoolSize <= 0 {
		return fmt.Errorf("VALKEY_POOL_SIZE must be > 0")
	}
	if c.ValkeyStreamPoolSize <= 0 {
		return fmt.Errorf("VALKEY_STREAM_POOL_SIZE must be > 0")
	}
	for _, d := range []struct {
		key   string
		value time.Duration
	}{
		{"TICKET_TTL", c.TicketTTL},
		{"TICKET_MINT_RATE_WINDOW", c.TicketMintRateWindow},
		{"STREAM_RETENTION_WINDOW", c.StreamRetentionWindow},
		{"HEARTBEAT_INTERVAL", c.HeartbeatInterval},
	} {
		if d.value < time.Millisecond {
			return fmt.Errorf("%s must be at least 1ms", d.key)
		}
	}
	return nil
}

func getEnvOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvRoles(key string, fallback []string) ([]string, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	var roles []string
	for _, entry := range strings.Split(v, ",") {
		role := strings.TrimSpace(entry)
		if role == "" {
			return nil, fmt.Errorf("%s must list roles separated by commas, none blank", key)
		}
		if !slices.Contains(roles, role) {
			roles = append(roles, role)
		}
	}
	return roles, nil
}

func getEnvInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return i, nil
}

func getEnvBool(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback, fmt.Errorf("%s must be true or false, got %q", key, v)
	}
	return b, nil
}

func getEnvDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration: %w", key, err)
	}
	return d, nil
}
