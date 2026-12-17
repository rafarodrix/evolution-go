package webhook_producer

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestLegacyWebhookDoesNotFollowRedirect(t *testing.T) {
	var calls atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	p := &webhookProducer{}
	err, body, status := p.sendWebhook(redirect.URL, []byte("sensitive"), "test")
	if err == nil || status != http.StatusTemporaryRedirect || calls.Load() != 0 || len(body) != 0 {
		t.Fatalf("unexpected redirect result: status=%d calls=%d err=%v", status, calls.Load(), err)
	}
}

func TestLegacyWebhookDiscardsResponse(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("sensitive response"))
	}))
	defer s.Close()
	p := &webhookProducer{}
	err, body, status := p.sendWebhook(s.URL, []byte("{}"), "test")
	if err != nil || status != http.StatusAccepted || len(body) != 0 {
		t.Fatalf("unexpected response: status=%d err=%v", status, err)
	}
}
