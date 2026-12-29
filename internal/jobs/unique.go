// Package jobs wires River persistent jobs, the unified ActiveUniqueStates
// unique-job policy and the delivery_lanes single-in-flight chain.
package jobs

import (
	"context"
	"database/sql"
	"errors"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

// Queue names configured in river.Config (docs/PLAN.md §17.4).
const (
	QueuePromptDelivery = "prompt_delivery"
	QueueAttachment     = "attachment"
	QueueSessionOps     = "session_ops"
	QueueMaintenance    = "maintenance"
)

const (
	promptDeliveryMaxAttempts = 50
	attachmentMaxAttempts     = 10
)

// ActiveUniqueStates excludes completed/cancelled/discarded. It MUST be used
// at every insertion point for job kinds that may be re-enqueued after
// completion (docs/PLAN.md §22.17(E)). Using the default UniqueOpts.ByState
// (which includes completed) leaves a completed job occupying the unique index
// and silently swallowing future re-enqueues.
var ActiveUniqueStates = []rivertype.JobState{
	rivertype.JobStateAvailable,
	rivertype.JobStatePending,
	rivertype.JobStateRunning,
	rivertype.JobStateScheduled,
	rivertype.JobStateRetryable,
}

// PromptDeliveryArgs is the River args for prompt_delivery jobs. It only
// carries the business prompt_id; delivery_seq and state live in outbox_prompts.
type PromptDeliveryArgs struct {
	PromptID string `json:"prompt_id"`
}

// Kind implements river.JobArgs.
func (PromptDeliveryArgs) Kind() string { return "prompt_delivery" }

// AttachmentUploadArgs is the River args for attachment_upload jobs. Only the
// tagged fields participate in the ByArgs unique key.
type AttachmentUploadArgs struct {
	ClientFileID string `json:"client_file_id" unique:"true"`
	UploadEpoch  int64  `json:"upload_epoch" unique:"true"`
	Reason       string `json:"reason"`
}

// Kind implements river.JobArgs.
func (AttachmentUploadArgs) Kind() string { return "attachment_upload" }

// InsertPromptDeliveryRiverTx is the single sanctioned way to enqueue a
// prompt_delivery job inside an existing transaction. Callers must not call
// riverClient.InsertTx directly with default UniqueOpts.
func InsertPromptDeliveryRiverTx(ctx context.Context, client *river.Client[*sql.Tx], tx *sql.Tx, promptID string) (*rivertype.JobInsertResult, error) {
	if client == nil {
		return nil, errors.New("jobs: nil river client")
	}
	if tx == nil {
		return nil, errors.New("jobs: nil transaction")
	}
	if promptID == "" {
		return nil, errors.New("jobs: empty prompt_id")
	}
	return client.InsertTx(ctx, tx, PromptDeliveryArgs{PromptID: promptID}, &river.InsertOpts{
		Queue:       QueuePromptDelivery,
		MaxAttempts: promptDeliveryMaxAttempts,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: ActiveUniqueStates,
		},
	})
}

// InsertPromptDeliveryRiver enqueues a prompt_delivery job outside a Bun
// transaction while still enforcing ActiveUniqueStates.
func InsertPromptDeliveryRiver(ctx context.Context, client *river.Client[*sql.Tx], promptID string) (*rivertype.JobInsertResult, error) {
	if client == nil {
		return nil, errors.New("jobs: nil river client")
	}
	if promptID == "" {
		return nil, errors.New("jobs: empty prompt_id")
	}
	return client.Insert(ctx, PromptDeliveryArgs{PromptID: promptID}, &river.InsertOpts{
		Queue:       QueuePromptDelivery,
		MaxAttempts: promptDeliveryMaxAttempts,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: ActiveUniqueStates,
		},
	})
}

// InsertAttachmentRiverTx enqueues an attachment_upload job inside tx.
func InsertAttachmentRiverTx(ctx context.Context, client *river.Client[*sql.Tx], tx *sql.Tx, args AttachmentUploadArgs) (*rivertype.JobInsertResult, error) {
	if client == nil {
		return nil, errors.New("jobs: nil river client")
	}
	if tx == nil {
		return nil, errors.New("jobs: nil transaction")
	}
	if args.ClientFileID == "" {
		return nil, errors.New("jobs: empty client_file_id")
	}
	return client.InsertTx(ctx, tx, args, &river.InsertOpts{
		Queue:       QueueAttachment,
		MaxAttempts: attachmentMaxAttempts,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: ActiveUniqueStates,
		},
	})
}

// InsertAttachmentRiver enqueues an attachment_upload job outside tx.
func InsertAttachmentRiver(ctx context.Context, client *river.Client[*sql.Tx], args AttachmentUploadArgs) (*rivertype.JobInsertResult, error) {
	if client == nil {
		return nil, errors.New("jobs: nil river client")
	}
	if args.ClientFileID == "" {
		return nil, errors.New("jobs: empty client_file_id")
	}
	return client.Insert(ctx, args, &river.InsertOpts{
		Queue:       QueueAttachment,
		MaxAttempts: attachmentMaxAttempts,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: ActiveUniqueStates,
		},
	})
}
