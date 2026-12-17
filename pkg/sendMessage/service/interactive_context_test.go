package send_service

import (
 "testing"
 waE2E "go.mau.fi/whatsmeow/proto/waE2E"
 "google.golang.org/protobuf/proto"
)

func TestInteractiveForwardingPreservesContext(t *testing.T) {
 score:=uint32(3)
 ctx:=&waE2E.ContextInfo{StanzaID:proto.String("original")}
 msg:=&waE2E.Message{InteractiveMessage:&waE2E.InteractiveMessage{ContextInfo:ctx}}
 if err:=applyInteractiveForwarding(msg,"InteractiveMessage",&score);err!=nil {t.Fatal(err)}
 if ctx.GetStanzaID()!="original" || !ctx.GetIsForwarded() || ctx.GetForwardingScore()!=3 {t.Fatal("context lost")}
}
func TestInteractiveForwardingRejectsMissingPayload(t *testing.T) {
 for _,kind:=range []string{"InteractiveMessage","ButtonsMessage","ListMessage"} {
  if err:=applyInteractiveForwarding(&waE2E.Message{},kind,nil);err==nil {t.Fatalf("missing %s accepted",kind)}
 }
}
