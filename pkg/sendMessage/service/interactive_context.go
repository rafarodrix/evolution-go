package send_service

import (
 "fmt"
 waE2E "go.mau.fi/whatsmeow/proto/waE2E"
 "google.golang.org/protobuf/proto"
)

// Apply forwarding metadata to the actual interactive message, including
// payloads inside the existing compatibility wrapper.
func applyInteractiveForwarding(msg *waE2E.Message, kind string, score *uint32) error {
 var ctx **waE2E.ContextInfo
 switch kind {
 case "InteractiveMessage":
  if msg.GetInteractiveMessage()==nil {return fmt.Errorf("interactive payload required")}
  ctx=&msg.InteractiveMessage.ContextInfo
 case "ListMessage":
  if msg.GetListMessage()==nil {return fmt.Errorf("list payload required")}
  ctx=&msg.ListMessage.ContextInfo
 case "ButtonsMessage":
  if msg.GetButtonsMessage()==nil {return fmt.Errorf("buttons payload required")}
  ctx=&msg.ButtonsMessage.ContextInfo
 default: return nil
 }
 if score!=nil && *score>0 {
  if *ctx==nil {*ctx=&waE2E.ContextInfo{}}
  (*ctx).ForwardingScore=score
  (*ctx).IsForwarded=proto.Bool(true)
 }
 return nil
}
