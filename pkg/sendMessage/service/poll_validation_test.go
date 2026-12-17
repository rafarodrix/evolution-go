package send_service

import "testing"

func TestValidatePollOptions(t *testing.T) {
	for _, tc := range []struct { question string; options []string; max int; valid bool }{
		{"Treino?", []string{"Sim","Não"}, 1, true},
		{"Treino?", []string{"Sim","Não"}, 2, true},
		{"", []string{"Sim","Não"}, 1, false},
		{"Treino?", []string{"Sim"," Sim "}, 1, false},
		{"Treino?", []string{"Sim"," "}, 1, false},
		{"Treino?", []string{"Sim","Não"}, 3, false},
		{"Treino?", []string{"Sim"}, 1, false},
	} {
		if got := validatePollOptions(tc.question,tc.options,tc.max); (got == nil) != tc.valid { t.Errorf("validation mismatch: %+v: %v",tc,got) }
	}
}
