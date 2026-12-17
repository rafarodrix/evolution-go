package whatsmeow_service

import (
 "strings"
 "go.mau.fi/whatsmeow/types"
)

// Normalize only presentation addresses; a sender alias is not evidence
// about a different peer, especially in outgoing direct messages.
func normalizeMessageSource(src *types.MessageSource) {
 sender,alt:=src.Sender.ToNonAD(),src.SenderAlt.ToNonAD()
 src.Sender,src.SenderAlt=sender,alt
 if sender.Server!=types.HiddenUserServer || alt.Server!=types.DefaultUserServer || alt.User=="" {return}
 for _,ch:=range alt.User {if ch<'0'||ch>'9' {return}}
 src.Sender,src.SenderAlt=alt,sender
 if !src.IsFromMe && !src.IsGroup && src.Chat.ToNonAD()==sender {src.Chat=alt}
}
func validClickID(raw any) bool {
 id,ok:=raw.(string)
 return ok && strings.TrimSpace(id)!=""
}
