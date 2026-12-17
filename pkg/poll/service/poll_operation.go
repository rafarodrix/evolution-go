package poll_service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"
)

var ErrPollIdempotencyConflict = errors.New("poll idempotency key reused with different request")

type PollOperation struct {
	MessageID string `json:"messageId"`
	ChatJID string `json:"chatJid"`
	State string `json:"state"`
	CreatedAt time.Time `json:"createdAt"`
}

func (s *pollService) FindPollOperation(ctx context.Context, instanceID,key,fingerprint string) (*PollOperation,error) {
	if s.migrationErr!=nil || s.db==nil { return nil,fmt.Errorf("poll storage unavailable") }
	if key=="" || instanceID=="" || len(key)>128 || len(fingerprint)!=64 { return nil,fmt.Errorf("invalid poll operation scope") }
	var op PollOperation
	var stored string
	err:=s.db.QueryRowContext(ctx,`SELECT message_id,chat_jid,dispatch_state,created_at,request_fingerprint FROM poll_catalog WHERE instance_id=$1 AND idempotency_key=$2`,instanceID,key).Scan(&op.MessageID,&op.ChatJID,&op.State,&op.CreatedAt,&stored)
	if errors.Is(err,sql.ErrNoRows) { return nil,nil }
	if err!=nil { return nil,err }
	if stored!=fingerprint { return nil,ErrPollIdempotencyConflict }
	return &op,nil
}

func (s *pollService) ReservePollOperation(ctx context.Context,instanceID,chat,messageID,question string,options []string,maxAnswer int,key,fingerprint string) (*PollOperation,bool,error) {
	if s.migrationErr!=nil || s.db==nil || instanceID=="" || chat=="" || messageID=="" || key=="" || len(key)>128 || len(fingerprint)!=64 || len(options)<2 || maxAnswer<1 || maxAnswer>len(options) { return nil,false,fmt.Errorf("invalid poll operation") }
	var op PollOperation
	err:=s.db.QueryRowContext(ctx,`INSERT INTO poll_catalog(instance_id,chat_jid,message_id,question,options,max_answer,dispatch_state,idempotency_key,request_fingerprint)
	VALUES($1,$2,$3,$4,$5,$6,'dispatching',$7,$8)
	ON CONFLICT(instance_id,idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
	RETURNING message_id,chat_jid,dispatch_state,created_at`,instanceID,chat,messageID,question,pq.Array(options),maxAnswer,key,fingerprint).Scan(&op.MessageID,&op.ChatJID,&op.State,&op.CreatedAt)
	if err==nil { return &op,true,nil }
	if !errors.Is(err,sql.ErrNoRows) { return nil,false,err }
	existing,err:=s.FindPollOperation(ctx,instanceID,key,fingerprint)
	if err!=nil { return nil,false,err }
	if existing==nil { return nil,false,fmt.Errorf("poll reservation unavailable; reconcile") }
	return existing,false,nil
}

 // GetPollOperation reads durable dispatch state without connecting to WhatsApp.
func (s *pollService) GetPollOperation(ctx context.Context, instanceID,key string) (*PollOperation,error) {
	if s.migrationErr!=nil || s.db==nil { return nil,fmt.Errorf("poll storage unavailable") }
	if instanceID=="" || key=="" || len(key)>128 || strings.TrimSpace(key)!=key { return nil,fmt.Errorf("invalid operation scope") }
	var op PollOperation
	err:=s.db.QueryRowContext(ctx,`SELECT message_id,chat_jid,dispatch_state,created_at FROM poll_catalog WHERE instance_id=$1 AND idempotency_key=$2`,instanceID,key).Scan(&op.MessageID,&op.ChatJID,&op.State,&op.CreatedAt)
	if errors.Is(err,sql.ErrNoRows) { return nil,nil }
	if err!=nil { return nil,err }
	return &op,nil
}
