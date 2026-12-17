package whatsmeow_service

import (
 "context"
 "errors"
 "io"
 "testing"
)

func TestReconnectClassification(t *testing.T) {
 for _,err:=range []error{io.EOF,io.ErrUnexpectedEOF,context.DeadlineExceeded} {
  if !transientReconnectError(err) {t.Fatalf("transient error rejected: %v",err)}
 }
 for _,err:=range []error{context.Canceled,errors.New("proxy authentication failed"),errors.New("unknown permanent error")} {
  if transientReconnectError(err) {t.Fatalf("unsafe retry accepted: %v",err)}
 }
}
func TestReconnectCancellationAndBudget(t *testing.T) {
 b:=&reconnectBudget{failures:5}
 if b.allow(context.Background(),io.EOF) {t.Fatal("budget exceeded")}
 b.reset()
 ctx,cancel:=context.WithCancel(context.Background());cancel()
 if b.allow(ctx,io.EOF) {t.Fatal("canceled retry accepted")}
}
