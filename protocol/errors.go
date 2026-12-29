package protocol

import "net/http"

// Gateway self-produced error codes (42xxx segment, §22.4).
const (
	// CodeMutationLocked: 409, details.reason=LOCKED|MUTATION_LOCKED; L1 structural mutation lease held.
	CodeMutationLocked = 42001
	// CodeIdempotencyKeyReused: 409, details.reason=IDEMPOTENCY_KEY_REUSED.
	CodeIdempotencyKeyReused = 42002
	// CodeFieldConflict: 409, details.reason=FIELD_CONFLICT; profile field-level version conflict.
	CodeFieldConflict = 42003
	// CodeQueueVersionConflict: 409, details.reason=QUEUE_VERSION_CONFLICT.
	CodeQueueVersionConflict = 42004
	// CodeMetadataConflict: 409, details.reason=METADATA_CONFLICT.
	CodeMetadataConflict = 42005
	// CodeInteractionAlreadyDecided: 409, details.reason=INTERACTION_ALREADY_DECIDED.
	CodeInteractionAlreadyDecided = 42006
	// CodePathForbiddenByPolicy: 403, details.reason=PATH_FORBIDDEN_BY_POLICY.
	CodePathForbiddenByPolicy = 42007
	// CodeUploadTooLarge: 413, details.reason=UPLOAD_TOO_LARGE.
	CodeUploadTooLarge = 42008
	// CodeAttachmentMissing: 409, details.reason=ATTACHMENT_MISSING.
	CodeAttachmentMissing = 42009
	// CodeTenantForbidden: 403, details.reason=TENANT_FORBIDDEN.
	CodeTenantForbidden = 42010
	// CodeAutoRecoveryFused: 409, details.reason=AUTO_RECOVERY_FUSED.
	CodeAutoRecoveryFused = 42011
	// CodeProxyRouteForbidden: 403, details.reason=PROXY_ROUTE_FORBIDDEN.
	CodeProxyRouteForbidden = 42012
	// CodeAppUpgradeRequired: 426, details.reason=APP_UPGRADE_REQUIRED.
	CodeAppUpgradeRequired = 42013
)

// HTTPStatusForGatewayCode maps a Gateway 42xxx code to its HTTP status.
func HTTPStatusForGatewayCode(code int) int {
	switch code {
	case CodeMutationLocked,
		CodeIdempotencyKeyReused,
		CodeFieldConflict,
		CodeQueueVersionConflict,
		CodeMetadataConflict,
		CodeInteractionAlreadyDecided,
		CodeAttachmentMissing,
		CodeAutoRecoveryFused:
		return http.StatusConflict
	case CodePathForbiddenByPolicy,
		CodeTenantForbidden,
		CodeProxyRouteForbidden:
		return http.StatusForbidden
	case CodeUploadTooLarge:
		return http.StatusRequestEntityTooLarge
	case CodeAppUpgradeRequired:
		return http.StatusUpgradeRequired
	default:
		return http.StatusInternalServerError
	}
}

// Upstream kap-server error codes passed through by the Gateway (§4.3 & error-codes.ts).
const (
	CodeSuccess = 0

	CodeValidationFailed = 40001

	CodeAuthProvisioningRequired = 40110
	CodeAuthTokenMissing         = 40111
	CodeAuthTokenUnauthorized    = 40112
	CodeAuthModelNotResolved     = 40113

	CodeHostNotAllowed    = 40301
	CodeFSWriteNotAllowed = 40302
	CodeFSContentChanged  = 41201

	CodeSessionNotFound     = 40401
	CodePromptNotFound      = 40402
	CodeMessageNotFound     = 40403
	CodeInteractionNotFound = 40404
	CodeTaskNotFound        = 40406
	CodeFileNotFound        = 40407
	CodeMCPNotFound         = 40408
	CodeFSPathNotFound      = 40409
	CodeWorkspaceNotFound   = 40410
	CodeFSPermissionDenied  = 40411
	CodeSkillNotFound       = 40415
	CodeTurnNotFound        = 40421
	CodeFSDirectoryNotFound = 40422

	CodeSessionBusy               = 40901
	CodeInteractionEnded          = 40902
	CodeTaskAlreadyFinished       = 40904
	CodeFSIsDirectory             = 40906
	CodeCompactionUnable          = 40910
	CodeSessionUndoUnavailable    = 40911
	CodeGoalAlreadyExists         = 40913
	CodeGoalNotFound              = 40914
	CodeGoalStatusInvalid         = 40915
	CodeGoalNotResumable          = 40916
	CodeGoalObjectiveEmpty        = 40917
	CodeGoalObjectiveTooLong      = 40918
	CodeGoalUnsupportedAgent      = 40920
	CodePageTokenMismatch         = 40922
	CodePromptIDConflict          = 40927
	CodeWireVersionTooLow         = 40930
	CodeSessionOccupied           = 40931
	CodeSessionStale              = 40932
	CodeAgentNotClosable          = 40939
	CodeTurnNotContinuable        = 40940
	CodeWorkspacePrimaryImmutable = 40941
	CodeUIPreferenceTypeMismatch  = 40942
	CodeWorktreeStateInvalid      = 40943
	CodeProjectUntrusted          = 40946

	CodeApprovalExpired = 41001
	CodeQuestionExpired = 41002
	CodeFileExpired     = 41003

	CodeFileTooLarge      = 41301
	CodeFSContentTooLarge = 41302
	CodeRequestTooLarge   = 41307

	CodeInternalError   = 50001
	CodeHostUnavailable = 50005

	CodeAuthRateLimited = 42901
)
