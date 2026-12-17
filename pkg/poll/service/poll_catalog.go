package poll_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/lib/pq"
)

// RegisterPoll records provider-accepted polls independently of message history storage.
// Repeated registration never overwrites the original option set.
func (s *pollService) RegisterPoll(ctx context.Context, instanceID, chat, messageID, question string, options []string, maxAnswer int) error {
	if s.migrationErr != nil || s.db == nil || instanceID == "" || chat == "" || messageID == "" || len(options) < 2 || maxAnswer < 1 || maxAnswer > len(options) {
		return fmt.Errorf("invalid poll catalog registration")
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO poll_catalog(instance_id,chat_jid,message_id,question,options,max_answer)
	VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(instance_id,chat_jid,message_id) DO NOTHING`, instanceID,chat,messageID,question,pq.Array(options),maxAnswer)
	if err != nil { return err }
	affected,err := result.RowsAffected()
	if err != nil || affected == 1 { return err }
	var same bool
	err = s.db.QueryRowContext(ctx, `SELECT question=$4 AND options=$5::text[] AND max_answer=$6 FROM poll_catalog WHERE instance_id=$1 AND chat_jid=$2 AND message_id=$3`,instanceID,chat,messageID,question,pq.Array(options),maxAnswer).Scan(&same)
	if err != nil { return err }
	if !same { return fmt.Errorf("conflicting poll catalog registration") }
	return nil
}

// PreparePoll reserves the exact message identity before contacting WhatsApp.
// A repeated identity is rejected even if the previous outcome is unknown.
func (s *pollService) PreparePoll(ctx context.Context, instanceID, chat, messageID, question string, options []string, maxAnswer int) error {
	if s.migrationErr != nil || s.db == nil || instanceID == "" || chat == "" || messageID == "" || len(options)<2 || maxAnswer<1 || maxAnswer>len(options) { return fmt.Errorf("invalid poll intent") }
	result,err:=s.db.ExecContext(ctx,`INSERT INTO poll_catalog(instance_id,chat_jid,message_id,question,options,max_answer,dispatch_state)
	VALUES($1,$2,$3,$4,$5,$6,'dispatching') ON CONFLICT(instance_id,chat_jid,message_id) DO NOTHING`,instanceID,chat,messageID,question,pq.Array(options),maxAnswer)
	if err!=nil { return err }
	n,err:=result.RowsAffected()
	if err!=nil { return err }
	if n!=1 { return fmt.Errorf("poll message identity already reserved; reconcile previous outcome") }
	return nil
}

func (s *pollService) MarkPollAccepted(ctx context.Context, instanceID, chat, messageID string) error {
	if s.migrationErr!=nil || s.db==nil { return fmt.Errorf("poll storage unavailable") }
	result,err:=s.db.ExecContext(ctx,`UPDATE poll_catalog SET dispatch_state='accepted',accepted_at=COALESCE(accepted_at,NOW()) WHERE instance_id=$1 AND chat_jid=$2 AND message_id=$3 AND dispatch_state IN ('dispatching','accepted')`,instanceID,chat,messageID)
	if err!=nil { return err }
	n,err:=result.RowsAffected()
	if err!=nil { return err }
	if n!=1 { return fmt.Errorf("poll intent not found") }
	return nil
}

func (s *pollService) ResolvePollOptions(ctx context.Context, instanceID, chat, messageID string, hashes []string) ([]string,error) {
	if s.migrationErr != nil || s.db == nil { return nil, fmt.Errorf("poll catalog unavailable") }
	var options pq.StringArray
	var maxAnswer int
	err := s.db.QueryRowContext(ctx,`SELECT options,max_answer FROM poll_catalog WHERE instance_id=$1 AND chat_jid=$2 AND message_id=$3`,instanceID,chat,messageID).Scan(&options,&maxAnswer)
	if err != nil { return nil,err }
	if len(hashes)>maxAnswer { return nil,fmt.Errorf("too many poll selections") }
	return resolveOptionHashes(options,hashes)
}

func resolveOptionHashes(options, hashes []string) ([]string,error) {
	index := make(map[string]string,len(options))
	for _, option := range options {
		sum := sha256.Sum256([]byte(option))
		key := hex.EncodeToString(sum[:])
		if _, exists := index[key]; exists { return nil,fmt.Errorf("ambiguous poll options") }
		index[key] = option
	}
	result := make([]string,0,len(hashes))
	seen := make(map[string]bool,len(hashes))
	for _, hash := range hashes {
		label,ok := index[hash]
		if !ok || seen[hash] { return nil,fmt.Errorf("unknown or duplicate poll option hash") }
		seen[hash]=true
		result=append(result,label)
	}
	return result,nil
}


// ReconcilePollReceipt is a no-op for ordinary messages. It cannot create
// catalog rows or change a different instance/chat's dispatch state.
func (s *pollService) ReconcilePollReceipt(ctx context.Context, instanceID, chat, messageID string) error {
 if s.migrationErr != nil || s.db == nil { return fmt.Errorf("poll storage unavailable") }
 if instanceID == "" || chat == "" || messageID == "" { return fmt.Errorf("invalid poll receipt scope") }
 _, err := s.db.ExecContext(ctx, `UPDATE poll_catalog SET dispatch_state='accepted',accepted_at=COALESCE(accepted_at,NOW()) WHERE instance_id=$1 AND chat_jid=$2 AND message_id=$3 AND dispatch_state='dispatching'`,instanceID,chat,messageID)
 return err
}
