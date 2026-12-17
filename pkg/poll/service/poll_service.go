package poll_service

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/poll/model"
	"github.com/google/uuid"
	"github.com/lib/pq"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// PollService define a interface para gerenciamento de votos de enquetes
type PollService interface {
	ReconcilePollReceipt(ctx context.Context, instanceID, chat, messageID string) error
	GetPollOperation(ctx context.Context, instanceID,key string) (*PollOperation,error)
	FindPollOperation(ctx context.Context, instanceID, key, fingerprint string) (*PollOperation, error)
	ReservePollOperation(ctx context.Context, instanceID, chat, messageID, question string, options []string, maxAnswer int, key, fingerprint string) (*PollOperation, bool, error)
	PreparePoll(ctx context.Context, instanceID, chat, messageID, question string, options []string, maxAnswer int) error
	MarkPollAccepted(ctx context.Context, instanceID, chat, messageID string) error
	RegisterPoll(ctx context.Context, instanceID, chat, messageID, question string, options []string, maxAnswer int) error
	ResolvePollOptions(ctx context.Context, instanceID, chat, messageID string, hashes []string) ([]string, error)
	// SavePollVote salva um voto de enquete no banco de dados
	SavePollVote(ctx context.Context, vote *model.PollVote) error

	// GetPollResults retorna os resultados de uma enquete
	GetPollResults(ctx context.Context, pollMessageID string, instanceID string) (*model.PollResults, error)
}

type pollService struct {
	db            *sql.DB
	loggerWrapper *logger_wrapper.LoggerManager
	migrationErr error
}

// NewPollService cria uma nova instância do serviço de polls
func NewPollService(db *sql.DB, loggerWrapper *logger_wrapper.LoggerManager) PollService {
	service := &pollService{
		db:            db,
		loggerWrapper: loggerWrapper,
	}

	// Auto-migration: criar tabela se não existir
	if err := service.autoMigrate(); err != nil {
		service.migrationErr = err
		if loggerWrapper != nil { loggerWrapper.GetLogger("poll-service").LogError("[POLL] Auto-migration failed") }
	}

	return service
}

// autoMigrate cria a tabela poll_votes se não existir
func (s *pollService) autoMigrate() error {
	if s.db == nil { return fmt.Errorf("poll users database unavailable") }
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS poll_votes (
			id VARCHAR(255) PRIMARY KEY,
			company_id VARCHAR(255) NOT NULL,
			instance_id VARCHAR(255) NOT NULL,
			poll_message_id VARCHAR(255) NOT NULL,
			poll_chat_jid VARCHAR(255) NOT NULL,
			vote_message_id VARCHAR(255) NOT NULL,
			voter_jid VARCHAR(255) NOT NULL,
			voter_phone VARCHAR(255),
			voter_name VARCHAR(255),
			selected_options TEXT[] NOT NULL DEFAULT '{}',
			voted_at TIMESTAMP NOT NULL DEFAULT NOW(),
			received_at TIMESTAMP NOT NULL DEFAULT NOW()
		);
		
		ALTER TABLE poll_votes DROP CONSTRAINT IF EXISTS unique_vote_per_poll;
		CREATE UNIQUE INDEX IF NOT EXISTS idx_poll_votes_scoped_vote ON poll_votes(company_id, instance_id, poll_chat_jid, poll_message_id, voter_jid);
		CREATE INDEX IF NOT EXISTS idx_poll_votes_company ON poll_votes(company_id);
		CREATE INDEX IF NOT EXISTS idx_poll_votes_instance ON poll_votes(instance_id);
		CREATE INDEX IF NOT EXISTS idx_poll_votes_poll_message ON poll_votes(poll_message_id);
		CREATE INDEX IF NOT EXISTS idx_poll_votes_chat ON poll_votes(poll_chat_jid);
		CREATE INDEX IF NOT EXISTS idx_poll_votes_voter ON poll_votes(voter_jid);
		CREATE TABLE IF NOT EXISTS poll_catalog (
			instance_id VARCHAR(255) NOT NULL,
			chat_jid VARCHAR(255) NOT NULL,
			message_id VARCHAR(255) NOT NULL,
			question TEXT NOT NULL,
			options TEXT[] NOT NULL,
			max_answer INTEGER NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY(instance_id, chat_jid, message_id)
		);
		ALTER TABLE poll_catalog ADD COLUMN IF NOT EXISTS dispatch_state TEXT NOT NULL DEFAULT 'accepted';
		ALTER TABLE poll_catalog ADD COLUMN IF NOT EXISTS accepted_at TIMESTAMPTZ;
		CREATE INDEX IF NOT EXISTS idx_poll_catalog_dispatch ON poll_catalog(dispatch_state,created_at);
		ALTER TABLE poll_catalog ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(128);
		ALTER TABLE poll_catalog ADD COLUMN IF NOT EXISTS request_fingerprint VARCHAR(64);
		CREATE UNIQUE INDEX IF NOT EXISTS idx_poll_catalog_idempotency ON poll_catalog(instance_id,idempotency_key) WHERE idempotency_key IS NOT NULL;
	`

	// Migration errors are retained and exposed as storage unavailable.

	_, err := s.db.Exec(createTableSQL)
	if err != nil {
		return fmt.Errorf("failed to create poll_votes table: %w", err)
	}

	return nil
}

// SavePollVote salva um voto de enquete no banco de dados (NÃO-INVASIVO)
func (s *pollService) SavePollVote(ctx context.Context, vote *model.PollVote) error {
	if s.migrationErr != nil { return fmt.Errorf("poll storage unavailable") }
	if vote == nil || vote.InstanceID == "" || vote.PollMessageID == "" || vote.PollChatJid == "" || vote.VoterJid == "" || vote.VoteMessageID == "" || vote.VotedAt.IsZero() {
		return fmt.Errorf("incomplete poll vote identity")
	}
	// A LID is not a telephone number. Only an explicit phone JID is evidence.
	vote.VoterPhone = pollVoterPhone(vote.VoterJid)
	if vote.SelectedOptions == nil {
		vote.SelectedOptions = []string{}
	}
	// Garantir ID único
	if vote.ID == "" {
		vote.ID = uuid.New().String()
	}

	// Query INSERT com ON CONFLICT para evitar duplicatas (SEGURO)
	query := `
		INSERT INTO poll_votes (
			id, company_id, instance_id, poll_message_id, poll_chat_jid,
			vote_message_id, voter_jid, voter_phone, voter_name,
			selected_options, voted_at, received_at
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			$10, $11, $12
		)
		ON CONFLICT (company_id, instance_id, poll_chat_jid, poll_message_id, voter_jid)
		DO UPDATE SET
			selected_options = EXCLUDED.selected_options,
			vote_message_id = EXCLUDED.vote_message_id,
			voter_phone = EXCLUDED.voter_phone,
			voter_name = EXCLUDED.voter_name,
			voted_at = EXCLUDED.voted_at,
			received_at = EXCLUDED.received_at
		WHERE EXCLUDED.voted_at > poll_votes.voted_at
	`

	_, err := s.db.ExecContext(ctx, query,
		vote.ID,
		vote.CompanyID,
		vote.InstanceID,
		vote.PollMessageID,
		vote.PollChatJid,
		vote.VoteMessageID,
		vote.VoterJid,
		vote.VoterPhone,
		vote.VoterName,
		pq.Array(vote.SelectedOptions),
		vote.VotedAt,
		vote.ReceivedAt,
	)

	if err != nil {
		s.loggerWrapper.GetLogger("poll-service").LogError("[POLL] Failed to save vote: %v", err)
		return fmt.Errorf("failed to save poll vote: %w", err)
	}

	s.loggerWrapper.GetLogger("poll-service").LogInfo("[POLL] Vote saved successfully for poll %s", vote.PollMessageID)
	return nil
}

// GetPollResults retorna os resultados agregados de uma enquete
func (s *pollService) GetPollResults(ctx context.Context, pollMessageID string, instanceID string) (*model.PollResults, error) {
	if s.migrationErr != nil || instanceID == "" || pollMessageID == "" { return nil, fmt.Errorf("poll storage unavailable or incomplete scope") }
	s.loggerWrapper.GetLogger("poll-service").LogInfo("[POLL] Fetching results for poll %s", pollMessageID)

	query := `
		SELECT 
			id, company_id, instance_id, poll_message_id, poll_chat_jid,
			vote_message_id, voter_jid, voter_phone, voter_name,
			selected_options, voted_at, received_at
		FROM poll_votes
		WHERE poll_message_id = $1 AND instance_id = $2
		ORDER BY voted_at ASC
	`

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil { return nil, err }
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, query, pollMessageID, instanceID)
	if err != nil {
		s.loggerWrapper.GetLogger("poll-service").LogError("[POLL] Failed to query votes: %v", err)
		return nil, fmt.Errorf("failed to query poll votes: %w", err)
	}
	defer rows.Close()

	var votes []model.PollVote
	var knownChat, knownCompany string
	optionCounts := make(map[string]int)

	for rows.Next() {
		var vote model.PollVote
		var selectedOptions pq.StringArray

		err := rows.Scan(
			&vote.ID,
			&vote.CompanyID,
			&vote.InstanceID,
			&vote.PollMessageID,
			&vote.PollChatJid,
			&vote.VoteMessageID,
			&vote.VoterJid,
			&vote.VoterPhone,
			&vote.VoterName,
			&selectedOptions,
			&vote.VotedAt,
			&vote.ReceivedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan poll vote: %w", err)
		}

		// Converter array do PostgreSQL para []string
		if knownChat == "" {
			knownChat, knownCompany = vote.PollChatJid, vote.CompanyID
		} else if knownChat != vote.PollChatJid || knownCompany != vote.CompanyID {
			return nil, fmt.Errorf("ambiguous poll scope")
		}
		vote.VoterPhone = pollVoterPhone(vote.VoterJid)
		vote.SelectedOptions = []string(selectedOptions)
		if len(vote.SelectedOptions) == 0 {
			continue // withdrawal tombstone: retained for ordering, not counted
		}

		// Contar opções
		for _, option := range vote.SelectedOptions {
			optionCounts[option]++
		}

		votes = append(votes, vote)
	}

	if err = rows.Err(); err != nil {
		s.loggerWrapper.GetLogger("poll-service").LogError("[POLL] Rows iteration error: %v", err)
		return nil, fmt.Errorf("error iterating votes: %w", err)
	}

	if err := rows.Close(); err != nil { return nil, err }
	// A known catalog entry identifies a poll even before its first vote.
	var catalogCount int
	var catalogChat string
	if err := tx.QueryRowContext(ctx, "SELECT count(*), COALESCE(min(chat_jid),'') FROM poll_catalog WHERE instance_id=$1 AND message_id=$2", instanceID, pollMessageID).Scan(&catalogCount,&catalogChat); err != nil { return nil,err }
	if catalogCount > 1 || (catalogCount == 1 && knownChat != "" && knownChat != catalogChat) { return nil, fmt.Errorf("ambiguous poll catalog scope") }
	if knownChat == "" { knownChat = catalogChat }
	if err := tx.Commit(); err != nil { return nil, err }

	// Verificar se há votos antes de construir resultado
	if len(votes) == 0 {
		s.loggerWrapper.GetLogger("poll-service").LogInfo("[POLL] No votes found for poll %s", pollMessageID)
		return &model.PollResults{
			PollMessageID: pollMessageID,
			PollChatJid:   knownChat,
			TotalVotes:    0,
			Votes:         []model.PollVote{},
			OptionCounts:  make(map[string]int),
			Voters:        []model.VoterInfo{},
		}, nil
	}

	// Construir informações dos votantes
	voters := make([]model.VoterInfo, len(votes))
	for i, vote := range votes {
		voters[i] = model.VoterInfo{
			Jid:             vote.VoterJid,
			Phone:           vote.VoterPhone,
			Name:            vote.VoterName,
			SelectedOptions: vote.SelectedOptions,
			VotedAt:         vote.VotedAt,
		}
	}

	results := &model.PollResults{
		PollMessageID: pollMessageID,
		PollChatJid:   votes[0].PollChatJid,
		TotalVotes:    len(votes),
		Votes:         votes,
		OptionCounts:  optionCounts,
		Voters:        voters,
	}

	s.loggerWrapper.GetLogger("poll-service").LogInfo("[POLL] Found %d votes for poll %s", len(votes), pollMessageID)
	return results, nil
}

// pollVoterPhone never interprets a LID as a phone number.
func pollVoterPhone(jid string) string {
 user, domain, ok := strings.Cut(jid, "@")
 if !ok || domain != "s.whatsapp.net" || user == "" { return "" }
 user, _, _ = strings.Cut(user, ":")
 if user == "" { return "" }
 for _, ch := range user { if ch < '0' || ch > '9' { return "" } }
 return user
}

// BuildPollVoteFromEvent constrói um model.PollVote a partir de eventos do WhatsApp (HELPER SEGURO)
// NOTA: Espera que voteInfo já tenha passado pelo JID swap (Sender = número real)
func BuildPollVoteFromEvent(
	pollInfo *types.MessageInfo,
	voteInfo *types.MessageInfo,
	decryptedVote *waProto.PollVoteMessage,
	companyID string,
	instanceID string,
) *model.PollVote {
	// Extrair opções selecionadas (hashes SHA-256)
	selectedOptions := make([]string, len(decryptedVote.SelectedOptions))
	for i, option := range decryptedVote.SelectedOptions {
		selectedOptions[i] = fmt.Sprintf("%x", option) // Converte bytes para hex
	}

	// Extrair telefone do votante
	// NOTA: O JID swap já foi feito antes de chegar aqui!
	// Se havia LID+WhatsApp, o Sender JÁ É o número real (@s.whatsapp.net) e SenderAlt é o LID
	voterPhone := pollVoterPhone(voteInfo.Sender.String())

	return &model.PollVote{
		ID:              uuid.New().String(),
		CompanyID:       companyID,
		InstanceID:      instanceID,
		PollMessageID:   pollInfo.ID,
		PollChatJid:     pollInfo.Chat.String(),
		VoteMessageID:   voteInfo.ID,
		VoterJid:        voteInfo.Sender.String(),
		VoterPhone:      voterPhone,
		VoterName:       voteInfo.PushName,
		SelectedOptions: selectedOptions,
		VotedAt:         voteInfo.Timestamp,
		ReceivedAt:      time.Now(),
	}
}
