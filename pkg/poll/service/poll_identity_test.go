package poll_service

import "testing"

func TestPollVoterPhone(t *testing.T) {
	for jid, want := range map[string]string{
		"5511999999999@s.whatsapp.net":"5511999999999",
		"5511999999999:3@s.whatsapp.net":"5511999999999",
		"123456@lid":"",
		"123456@g.us":"",
		"invalid@s.whatsapp.net":"",
	} {
		if got := pollVoterPhone(jid); got != want { t.Errorf("unexpected phone for %q: %q",jid,got) }
	}
}
