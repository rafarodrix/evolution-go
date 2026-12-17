package webhook_producer

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

// ValidateQueueSettings rejects invalid explicit settings before the queue starts.
// Errors identify variables, never their contents.
func ValidateQueueSettings() error {
	if raw := strings.TrimSpace(os.Getenv("WEBHOOK_DURABLE_QUEUE")); raw != "" {
		if _, err := strconv.ParseBool(raw); err != nil {
			return errors.New("invalid WEBHOOK_DURABLE_QUEUE")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WEBHOOK_TIMEOUT_SECONDS")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 600 {
			return errors.New("invalid WEBHOOK_TIMEOUT_SECONDS (expected 1..600)")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WEBHOOK_RETENTION")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return errors.New("invalid WEBHOOK_RETENTION")
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WEBHOOK_RETRY_DELAYS")); raw != "" {
		if _, err := parseRetryDelays(raw); err != nil {
			return errors.New("invalid WEBHOOK_RETRY_DELAYS")
		}
	}
	return nil
}
