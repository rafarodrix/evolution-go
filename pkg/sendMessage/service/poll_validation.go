package send_service

import (
	"fmt"
	"strings"
)

// Validate before contacting the provider. Duplicate labels have identical vote hashes.
func validatePollOptions(question string, options []string, maxAnswer int) error {
	if strings.TrimSpace(question) == "" || len(options) < 2 || len(options) > 12 || maxAnswer < 1 || maxAnswer > len(options) {
		return fmt.Errorf("invalid poll question, option count or maxAnswer")
	}
	seen := make(map[string]bool, len(options))
	for _, option := range options {
		label := strings.TrimSpace(option)
		if label == "" || seen[label] {
			return fmt.Errorf("empty or duplicate poll option")
		}
		seen[label] = true
	}
	return nil
}
