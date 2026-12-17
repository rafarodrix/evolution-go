package webhook_producer

import "testing"

func TestFallbackCapacity(t *testing.T) {
 p:=&webhookProducer{}
 if p.reserveFallback(maxFallbackBytes+1) {t.Fatal("oversized payload admitted")}
 for i:=0;i<maxFallbackEvents;i++ {if !p.reserveFallback(1) {t.Fatal("premature rejection")}}
 if p.reserveFallback(1) {t.Fatal("event limit exceeded")}
 p.releaseFallback(1)
 if !p.reserveFallback(1) {t.Fatal("capacity not released")}
}
func TestFallbackByteCapacity(t *testing.T) {
 p:=&webhookProducer{}
 if !p.reserveFallback(maxFallbackBytes) || p.reserveFallback(1) {t.Fatal("byte limit not enforced")}
 p.releaseFallback(maxFallbackBytes)
 if !p.reserveFallback(1) {t.Fatal("byte capacity not released")}
}
