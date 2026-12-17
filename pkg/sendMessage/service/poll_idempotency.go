package send_service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
)

// Hash the full request except transport message ID and the idempotency key itself.
func pollRequestFingerprint(data *PollStruct) (string,error) {
	if data==nil || data.IdempotencyKey=="" || len(data.IdempotencyKey)>128 || strings.TrimSpace(data.IdempotencyKey)!=data.IdempotencyKey { return "",fmt.Errorf("invalid idempotency key") }
	copy:=*data
	copy.Id=""
	copy.IdempotencyKey=""
	encoded,err:=json.Marshal(copy)
	if err!=nil { return "",err }
	return fmt.Sprintf("%x",sha256.Sum256(encoded)),nil
}
