package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_Defaults(t *testing.T) {
	t.Setenv("APP_ENV", "")

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, "dev", cfg.AppEnv)
	assert.Equal(t, 8080, cfg.HTTPPort)
	assert.Equal(t, 9090, cfg.MetricsPort)
	assert.Equal(t, "localhost:6379", cfg.ValkeyAddr)
	assert.Equal(t, 60*time.Second, cfg.TicketTTL)
	assert.Equal(t, 10, cfg.TicketMintRateMax)
	assert.Equal(t, 60*time.Second, cfg.TicketMintRateWindow)
	assert.Equal(t, 10*time.Minute, cfg.StreamRetentionWindow)
	assert.Equal(t, 15*time.Minute, cfg.StreamKeyTTL)
	assert.Equal(t, 5, cfg.ConnectionCapPerUser)
	assert.Equal(t, 15*time.Second, cfg.HeartbeatInterval)
	assert.Equal(t, "config/routing.yaml", cfg.RoutingConfigPath)
	assert.True(t, cfg.CallerIdentityCheck, "the caller check is on unless switched off")
	assert.Equal(t, []string{"iam-system", "llm-system"}, cfg.InternalCallerRoles)
}

func TestLoad_InternalCallerRoles(t *testing.T) {
	valid := map[string]struct {
		value string
		want  []string
	}{
		"one role":                     {"billing-system", []string{"billing-system"}},
		"several roles":                {"iam-system,llm-system,billing-system", []string{"iam-system", "llm-system", "billing-system"}},
		"spaces around entries":        {"  iam-system , llm-system  ", []string{"iam-system", "llm-system"}},
		"a repeated role is kept once": {"iam-system,iam-system", []string{"iam-system"}},
	}
	for name, tc := range valid {
		t.Run(name, func(t *testing.T) {
			t.Setenv("INTERNAL_CALLER_ROLES", tc.value)
			cfg, err := Load()
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.InternalCallerRoles)
		})
	}
	for _, value := range []string{",", "iam-system,", ",iam-system", "iam-system, ,llm-system", "   ,"} {
		t.Run("blank entry in "+value, func(t *testing.T) {
			t.Setenv("INTERNAL_CALLER_ROLES", value)
			cfg, err := Load()
			assert.Nil(t, cfg)
			assert.EqualError(t, err, "INTERNAL_CALLER_ROLES must list roles separated by commas, none blank")
		})
	}
}

func TestLoad_TheCallerCheckMayBeOffOnlyWithoutAMesh(t *testing.T) {
	for _, env := range []string{"local", "dev", "test"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv("APP_ENV", env)
			t.Setenv("CALLER_IDENTITY_CHECK", "false")
			cfg, err := Load()
			require.NoError(t, err)
			assert.False(t, cfg.CallerIdentityCheck)
		})
	}
	for _, env := range []string{"staging", "prod"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv("APP_ENV", env)
			t.Setenv("CALLER_IDENTITY_CHECK", "false")
			_, err := Load()
			assert.ErrorContains(t, err, "CALLER_IDENTITY_CHECK")
		})
	}
	t.Run("not a boolean", func(t *testing.T) {
		t.Setenv("CALLER_IDENTITY_CHECK", "maybe")
		_, err := Load()
		assert.ErrorContains(t, err, "CALLER_IDENTITY_CHECK")
	})
}

func TestLoad_EnvOverrides(t *testing.T) {
	t.Setenv("HTTP_PORT", "9090")
	t.Setenv("VALKEY_ADDR", "valkey.internal:6379")
	t.Setenv("TICKET_TTL", "30s")
	t.Setenv("TICKET_MINT_RATE_MAX", "5")
	t.Setenv("CONNECTION_CAP_PER_USER", "3")
	t.Setenv("ROUTING_CONFIG_PATH", "/etc/workflow-stream-gateway/routing.yaml")

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, 9090, cfg.HTTPPort)
	assert.Equal(t, "valkey.internal:6379", cfg.ValkeyAddr)
	assert.Equal(t, 30*time.Second, cfg.TicketTTL)
	assert.Equal(t, 5, cfg.TicketMintRateMax)
	assert.Equal(t, 3, cfg.ConnectionCapPerUser)
	assert.Equal(t, "/etc/workflow-stream-gateway/routing.yaml", cfg.RoutingConfigPath)
}

func TestLoad_MalformedValuesFailFast(t *testing.T) {
	for name, env := range map[string][2]string{
		"int":      {"HTTP_PORT", "not-a-number"},
		"duration": {"TICKET_TTL", "soon"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(env[0], env[1])
			_, err := Load()
			assert.ErrorContains(t, err, env[0])
		})
	}
}

func TestLoad_RejectsUnknownAppEnv(t *testing.T) {
	for _, env := range []string{"production", "development", "qa"} {
		t.Setenv("APP_ENV", env)
		_, err := Load()
		assert.ErrorContains(t, err, "APP_ENV", env)
	}
}

func TestLoad_AcceptsEveryPlatformAppEnv(t *testing.T) {
	for _, env := range []string{"local", "dev", "test", "staging", "prod"} {
		t.Setenv("APP_ENV", env)
		_, err := Load()
		assert.NoError(t, err, env)
	}
}

func TestLoad_NoEnvironmentNeedsAnInternalSecret(t *testing.T) {
	for _, env := range []string{"local", "dev", "test", "staging", "prod"} {
		t.Setenv("APP_ENV", env)
		_, err := Load()
		assert.NoError(t, err, env)
	}
}

func TestLoad_DefaultServiceName(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	cfg, err := Load()
	require.NoError(t, err)
	assert.Equal(t, "workflow-stream-gateway", cfg.OTELServiceName)
}

func TestValidate_RejectsInvalidHTTPPort(t *testing.T) {
	cfg := validConfig()
	cfg.HTTPPort = 0
	assert.ErrorContains(t, cfg.validate(), "HTTP_PORT")
}

func TestValidate_RejectsInvalidMetricsPort(t *testing.T) {
	cfg := validConfig()
	cfg.MetricsPort = 0
	assert.ErrorContains(t, cfg.validate(), "METRICS_PORT")
}

func TestValidate_RejectsNonPositiveTicketTTL(t *testing.T) {
	cfg := validConfig()
	cfg.TicketTTL = 0
	assert.ErrorContains(t, cfg.validate(), "TICKET_TTL")
}

func TestValidate_RejectsNonPositiveRateMax(t *testing.T) {
	cfg := validConfig()
	cfg.TicketMintRateMax = 0
	assert.ErrorContains(t, cfg.validate(), "TICKET_MINT_RATE_MAX")
}

func TestValidate_RejectsNonPositiveRateWindow(t *testing.T) {
	cfg := validConfig()
	cfg.TicketMintRateWindow = 0
	assert.ErrorContains(t, cfg.validate(), "TICKET_MINT_RATE_WINDOW")
}

func TestValidate_RejectsNonPositiveRetentionWindow(t *testing.T) {
	cfg := validConfig()
	cfg.StreamRetentionWindow = 0
	assert.ErrorContains(t, cfg.validate(), "STREAM_RETENTION_WINDOW")
}

func TestValidate_RejectsKeyTTLNotExceedingRetentionWindow(t *testing.T) {
	cfg := validConfig()
	cfg.StreamKeyTTL = cfg.StreamRetentionWindow
	assert.ErrorContains(t, cfg.validate(), "STREAM_KEY_TTL")
}

func TestValidate_RejectsNonPositiveConnectionCap(t *testing.T) {
	cfg := validConfig()
	cfg.ConnectionCapPerUser = 0
	assert.ErrorContains(t, cfg.validate(), "CONNECTION_CAP_PER_USER")
}

func TestValidate_RejectsNonPositiveHeartbeat(t *testing.T) {
	cfg := validConfig()
	cfg.HeartbeatInterval = 0
	assert.ErrorContains(t, cfg.validate(), "HEARTBEAT_INTERVAL")
}

func validConfig() *Config {
	return &Config{
		AppEnv:                "dev",
		HTTPPort:              8080,
		MetricsPort:           9090,
		TicketTTL:             60 * time.Second,
		TicketMintRateMax:     10,
		TicketMintRateWindow:  60 * time.Second,
		StreamRetentionWindow: 10 * time.Minute,
		StreamKeyTTL:          15 * time.Minute,
		ConnectionCapPerUser:  5,
		HeartbeatInterval:     15 * time.Second,
		ValkeyPoolSize:        20,
		ValkeyStreamPoolSize:  1000,
	}
}
