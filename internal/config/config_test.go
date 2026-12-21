package config_test

import (
	"bufio"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mrsobakin/itmo-avito-go/internal/config"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
)

func setExample(t *testing.T) {
	t.Helper()

	file, err := os.Open("../../.env.example")
	require.NoError(t, err)
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		name, value, ok := strings.Cut(line, "=")
		require.True(t, ok, line)
		t.Setenv(name, value)
	}

	require.NoError(t, scanner.Err())
}

func TestLoadExample(t *testing.T) {
	setExample(t)

	cfg, err := config.Load()
	require.NoError(t, err)

	assert.Equal(t, 3*time.Second, cfg.Push.TaskTimeout)
	assert.Equal(t, 3, cfg.Push.MaxAttempts)
	assert.Equal(t, retry.Backoff{
		Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, cfg.Push.Backoff)
	assert.InDelta(t, 20.0, cfg.Push.RateLimitRPS, 1e-9)
	assert.Equal(t, 40, cfg.Push.RateLimitBurst)
	assert.Equal(t, breaker.Options{FailureThreshold: 5, OpenTimeout: 10 * time.Second, SuccessThreshold: 2}, cfg.Push.Breaker)
	assert.Equal(t, retry.Backoff{Initial: time.Second, Max: time.Minute, Multiplier: 2, Jitter: 0.2}, cfg.Broker.Backoff)
	assert.Equal(t, config.Outbox{PollInterval: time.Second, BatchSize: 100}, cfg.Outbox)
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want string
	}{
		"task timeout below request timeout": {
			env:  map[string]string{"PUSH_TASK_TIMEOUT": "500ms"},
			want: "PUSH_TASK_TIMEOUT",
		},
		"initial above max": {
			env:  map[string]string{"PUSH_BACKOFF_INITIAL": "5s"},
			want: "PUSH_BACKOFF_INITIAL must not exceed PUSH_BACKOFF_MAX",
		},
		"multiplier below one": {
			env:  map[string]string{"BROKER_BACKOFF_MULTIPLIER": "0.5"},
			want: "BROKER_BACKOFF_MULTIPLIER",
		},
		"jitter out of range": {
			env:  map[string]string{"PUSH_BACKOFF_JITTER": "1"},
			want: "PUSH_BACKOFF_JITTER",
		},
		"non-numeric rps": {
			env:  map[string]string{"PUSH_RATE_LIMIT_RPS": "fast"},
			want: "PUSH_RATE_LIMIT_RPS must be a number",
		},
		"zero rps": {
			env:  map[string]string{"PUSH_RATE_LIMIT_RPS": "0"},
			want: "PUSH_RATE_LIMIT_RPS must be positive",
		},
		"missing breaker threshold": {
			env:  map[string]string{"PUSH_BREAKER_FAILURE_THRESHOLD": ""},
			want: "PUSH_BREAKER_FAILURE_THRESHOLD is required",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			setExample(t)

			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			_, err := config.Load()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}
