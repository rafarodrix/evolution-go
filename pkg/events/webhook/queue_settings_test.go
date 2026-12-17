package webhook_producer

import "testing"

func TestValidateQueueSettings(t *testing.T) {
	for _, key := range []string{"WEBHOOK_DURABLE_QUEUE", "WEBHOOK_TIMEOUT_SECONDS", "WEBHOOK_RETENTION", "WEBHOOK_RETRY_DELAYS"} {
		t.Setenv(key, "")
	}
	if err := ValidateQueueSettings(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ key, value string }{
		{"WEBHOOK_DURABLE_QUEUE", "maybe"},
		{"WEBHOOK_TIMEOUT_SECONDS", "601"},
		{"WEBHOOK_TIMEOUT_SECONDS", "0"},
		{"WEBHOOK_RETENTION", "-1h"},
		{"WEBHOOK_RETRY_DELAYS", "5s,0s"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if err := ValidateQueueSettings(); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	t.Setenv("WEBHOOK_DURABLE_QUEUE", "true")
	t.Setenv("WEBHOOK_TIMEOUT_SECONDS", "10")
	t.Setenv("WEBHOOK_RETENTION", "72h")
	t.Setenv("WEBHOOK_RETRY_DELAYS", "5s,15s,1m")
	if err := ValidateQueueSettings(); err != nil {
		t.Fatal(err)
	}
}
