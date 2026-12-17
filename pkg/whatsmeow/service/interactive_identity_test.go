package whatsmeow_service

import (
 "testing"
 "go.mau.fi/whatsmeow/types"
)
func TestNormalizeMessageSourcePreservesPeer(t *testing.T) {
 lid:=types.NewJID("123",types.HiddenUserServer)
 phone:=types.NewJID("5511999999999",types.DefaultUserServer)
 peer:=types.NewJID("456",types.HiddenUserServer)
 for _,tc:=range []struct{chat types.JID; outgoing,group bool; want types.JID}{
 {lid,false,false,phone},{peer,false,false,peer},{peer,true,false,peer},{lid,true,false,lid},{lid,false,true,lid},
 } {
  src:=types.MessageSource{Chat:tc.chat,Sender:lid,SenderAlt:phone,IsFromMe:tc.outgoing,IsGroup:tc.group}
  normalizeMessageSource(&src)
  if src.Chat!=tc.want || src.Sender!=phone || src.SenderAlt!=lid {t.Fatalf("unexpected source: %+v",src)}
 }
}
func TestClickID(t *testing.T) {
 if validClickID("") || validClickID(" ") || validClickID(nil) || !validClickID("row_1") {t.Fatal("invalid click identity")}
}
