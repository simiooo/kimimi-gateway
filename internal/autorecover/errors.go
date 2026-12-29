// Package autorecover implements the Gateway "never crash" auto-recovery
// layer: BridgeError normalisation and routing, the six recovery gates,
// recovery_records PK claim/claim ledger, context note atomic claiming with a
// hard delivery cap, managed config.toml hook installation, the hook-relay
// CLI and the internal hook / management HTTP handlers.
package autorecover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
)

// ErrorCategory classifies a normalised bridge error.
type ErrorCategory string

const (
	CategoryTransientNetwork  ErrorCategory = "transient_network"
	CategoryContextLength     ErrorCategory = "context_length"
	CategoryRateLimit         ErrorCategory = "rate_limit"
	CategoryProviderModel     ErrorCategory = "provider_model"
	CategoryProcessRestart    ErrorCategory = "process_restart"
	CategoryAttachmentMissing ErrorCategory = "attachment_missing"
	CategoryAuthForbidden     ErrorCategory = "auth_forbidden"
	CategoryQuotaExceeded     ErrorCategory = "quota_exceeded"
	CategoryParamInvalid      ErrorCategory = "param_invalid"
	CategoryUserHalt          ErrorCategory = "user_halt"
	CategoryPermission        ErrorCategory = "permission"
	CategoryInternalGateway   ErrorCategory = "internal_gateway"
	CategoryUnknown           ErrorCategory = "unknown"
)

// SideEffectState describes how certain we are that a failed turn produced
// host-local side effects.
type SideEffectState string

const (
	SideEffectNone      SideEffectState = "none"
	SideEffectUnknown   SideEffectState = "unknown"
	SideEffectCommitted SideEffectState = "committed"
	SideEffectPartial   SideEffectState = "partial"
)

// Upstream and gateway numeric error codes referenced by the gates.
const (
	CodeAuthProvisioningRequired = 40110
	CodeAuthInvalidToken         = 40111
	CodeAuthExpiredToken         = 40112
	CodeModelNotConfigured       = 40113
	CodeModelNotFound            = 40413
	CodeForbiddenHTTP            = 403
	CodeTenantForbidden          = 42010
	CodeParamInvalid             = 40001
	CodeFieldConflict            = 42002
	CodeInvalidRequest           = 42003
	CodeSessionBusyContinue      = 40901
	CodeTurnNotContinuable       = 40940
	CodeCompactionInProgress     = 40910
	CodeAutoRecoveryFused        = 42011
)

// ErrAutoRecoveryFused is matched (via errors.Is) when automatic recovery
// budget is exhausted.
var ErrAutoRecoveryFused = errors.New("autorecover: auto recovery fused")

// AutoRecoveryFusedError carries the HTTP 409 / code 42011 envelope details
// for a fused auto-recovery session.
type AutoRecoveryFusedError struct {
	SessionID   string
	Consecutive int
	Max         int
}

func (e *AutoRecoveryFusedError) Error() string {
	return fmt.Sprintf("autorecover: auto recovery fused for session %s (%d/%d)", e.SessionID, e.Consecutive, e.Max)
}

func (e *AutoRecoveryFusedError) Is(target error) bool { return target == ErrAutoRecoveryFused }

func (e *AutoRecoveryFusedError) HTTPStatus() int { return 409 }

func (e *AutoRecoveryFusedError) Code() int { return CodeAutoRecoveryFused }

func (e *AutoRecoveryFusedError) Details() map[string]any {
	return map[string]any{
		"reason":                      "AUTO_RECOVERY_FUSED",
		"consecutive_auto_recoveries": e.Consecutive,
		"max_auto_recoveries":         e.Max,
	}
}

// BridgeError is the normalised representation of any error entering the
// Gateway recovery planner.
type BridgeError struct {
	Layer        string          `json:"layer"`
	NumericCode  int             `json:"numeric_code"`
	Category     ErrorCategory   `json:"category"`
	Message      string          `json:"message"`
	Retryable    bool            `json:"retryable"`
	SideEffect   SideEffectState `json:"side_effect"`
	FailedTurnID string          `json:"failed_turn_id,omitempty"`
	AgentID      string          `json:"agent_id,omitempty"`
	HTTPStatus   int             `json:"http_status,omitempty"`
	ErrorType    string          `json:"error_type,omitempty"`
}

// NewBridgeError is a small constructor for a BridgeError; Category is
// classified automatically when left empty.
func NewBridgeError(layer string, numericCode int, message string) BridgeError {
	return NormalizeBridgeErrorValue(BridgeError{
		Layer:       layer,
		NumericCode: numericCode,
		Message:     message,
	})
}

// NormalizeBridgeErrorValue fills defaults and classifies the category.
func NormalizeBridgeErrorValue(err BridgeError) BridgeError {
	if strings.TrimSpace(err.Layer) == "" {
		err.Layer = "gateway"
	}
	if strings.TrimSpace(err.AgentID) == "" {
		err.AgentID = "main"
	}
	if err.Category == "" {
		err.Category = ClassifyBridgeError(err)
	}
	if err.SideEffect == "" {
		err.SideEffect = SideEffectNone
	}
	return err
}

// NormalizeError converts a Go error (context, net, upstream-style errors)
// into a BridgeError. Plain errors are classified by message heuristics.
func NormalizeError(err error) BridgeError {
	if err == nil {
		return NormalizeBridgeErrorValue(BridgeError{
			Layer:    "gateway",
			Category: CategoryInternalGateway,
			Message:  "unknown nil error",
		})
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return NormalizeBridgeErrorValue(BridgeError{
			Layer:     "gateway",
			Category:  CategoryTransientNetwork,
			Message:   err.Error(),
			Retryable: true,
		})
	}
	if errors.Is(err, context.Canceled) {
		return NormalizeBridgeErrorValue(BridgeError{
			Layer:    "gateway",
			Category: CategoryUserHalt,
			Message:  err.Error(),
		})
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return NormalizeBridgeErrorValue(BridgeError{
			Layer:     "gateway",
			Category:  CategoryTransientNetwork,
			Message:   err.Error(),
			Retryable: true,
		})
	}
	return NormalizeBridgeErrorValue(BridgeError{
		Layer:   "gateway",
		Message: err.Error(),
	})
}

// ClassifyBridgeError infers an ErrorCategory from codes and message text.
func ClassifyBridgeError(err BridgeError) ErrorCategory {
	switch {
	case err.NumericCode >= 40110 && err.NumericCode <= 40112:
		return CategoryAuthForbidden
	case err.NumericCode == CodeModelNotConfigured || err.NumericCode == CodeModelNotFound:
		return CategoryProviderModel
	case err.NumericCode == CodeForbiddenHTTP || err.NumericCode == CodeTenantForbidden:
		return CategoryPermission
	case err.NumericCode == CodeParamInvalid || err.NumericCode == CodeFieldConflict || err.NumericCode == CodeInvalidRequest:
		return CategoryParamInvalid
	case err.NumericCode == 402:
		return CategoryQuotaExceeded
	case err.NumericCode == 429:
		if containsAny(strings.ToLower(err.Message), "quota", "insufficient", "billing", "配额", "余额") {
			return CategoryQuotaExceeded
		}
		return CategoryRateLimit
	case err.NumericCode >= 500 && err.NumericCode <= 599:
		return CategoryProviderModel
	}
	// HTTP status fallbacks.
	switch {
	case err.HTTPStatus == 401:
		return CategoryAuthForbidden
	case err.HTTPStatus == 402:
		return CategoryQuotaExceeded
	case err.HTTPStatus == 403:
		return CategoryPermission
	case err.HTTPStatus == 429:
		return CategoryRateLimit
	case err.HTTPStatus >= 500 && err.HTTPStatus <= 599:
		return CategoryProviderModel
	}

	msg := strings.ToLower(err.Message)
	switch {
	case containsAny(msg, "context_length", "context length", "maximum context", "context window", "too many tokens", "token limit", "prompt is too long", "exceeds the maximum", "上下文超长", "上下文过长"):
		return CategoryContextLength
	case containsAny(msg, "interrupted", "user_cancel", "user cancel", "cancelled by user", "canceled by user", "aborted by user", "用户停止"):
		return CategoryUserHalt
	case containsAny(msg, "quota", "insufficient_quota", "insufficient quota", "billing", "配额", "余额不足"):
		return CategoryQuotaExceeded
	case containsAny(msg, "rate limit", "rate_limit", "ratelimit", "too many requests", "限流"):
		return CategoryRateLimit
	case containsAny(msg, "model not found", "model_not_configured", "model not configured", "模型未配置", "模型不存在"):
		return CategoryProviderModel
	case containsAny(msg, "unauthorized", "authentication", "invalid api key", "invalid_api_key", "api key", "401", "鉴权", "未登录"):
		return CategoryAuthForbidden
	case containsAny(msg, "permission", "forbidden", "access denied", "acl", "403", "权限不足", "无权限"):
		return CategoryPermission
	case containsAny(msg, "invalid param", "invalid_param", "invalid argument", "bad request", "参数错误", "字段冲突"):
		return CategoryParamInvalid
	case containsAny(msg, "process restart", "process_restart", "restarted", "process exited", "host_cli_restarted", "进程重启", "重启恢复"):
		return CategoryProcessRestart
	case containsAny(msg, "attachment", "file_expired", "file expired", "附件"):
		return CategoryAttachmentMissing
	case containsAny(msg, "timeout", "timed out", "deadline", "connection", "network", "eof", "reset by peer", "unreachable", "temporarily", "502", "503", "504", "超时", "网络"):
		return CategoryTransientNetwork
	}
	if err.Layer == "model_provider" || err.Layer == "kimi_loop" || err.Layer == "kap_server" {
		return CategoryInternalGateway
	}
	return CategoryUnknown
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if n != "" && strings.Contains(s, n) {
			return true
		}
	}
	return false
}

// BridgeErrorFromStopFailure maps a StopFailure hook payload (errorType,
// errorMessage) into a BridgeError.
func BridgeErrorFromStopFailure(errorType, errorMessage string) BridgeError {
	msg := strings.TrimSpace(errorMessage)
	if msg == "" {
		msg = strings.TrimSpace(errorType)
	}
	err := BridgeError{
		Layer:      "model_provider",
		Message:    msg,
		ErrorType:  errorType,
		Retryable:  true,
		SideEffect: SideEffectNone,
	}
	lowerType := strings.ToLower(errorType)
	lowerMsg := strings.ToLower(msg)
	switch {
	case containsAny(lowerType, "context", "length") || containsAny(lowerMsg, "context_length", "context length", "maximum context", "too long"):
		err.Category = CategoryContextLength
	case containsAny(lowerType, "auth", "unauthorized", "401") || containsAny(lowerMsg, "401", "unauthorized", "invalid api key"):
		err.Category = CategoryAuthForbidden
		err.Retryable = false
		err.NumericCode = CodeAuthProvisioningRequired
	case containsAny(lowerType, "quota", "billing", "402") || containsAny(lowerMsg, "quota", "billing"):
		err.Category = CategoryQuotaExceeded
		err.Retryable = false
	case containsAny(lowerType, "rate", "429") || containsAny(lowerMsg, "429", "rate limit"):
		err.Category = CategoryRateLimit
		err.Retryable = false
	case containsAny(lowerType, "503", "502", "504", "timeout", "connection", "network", "eof", "overloaded", "serviceunavailable") ||
		containsAny(lowerMsg, "503", "502", "504", "timeout", "connection", "network", "eof"):
		err.Category = CategoryTransientNetwork
	default:
		err.Category = ClassifyBridgeError(err)
		if err.Category == CategoryUnknown {
			err.Category = CategoryInternalGateway
		}
	}
	if err.Category == CategoryAuthForbidden || err.Category == CategoryQuotaExceeded || err.Category == CategoryRateLimit {
		err.Retryable = false
	}
	return NormalizeBridgeErrorValue(err)
}

var (
	reISOTimestamp = regexp.MustCompile(`\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[^ \t\r\n]*`)
	reUUID         = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	reULID         = regexp.MustCompile(`(?i)\b[0-9A-HJKMNP-TV-Z]{26}\b`)
	reLongHex      = regexp.MustCompile(`\b[0-9a-fA-F]{8,}\b`)
	reLongDigits   = regexp.MustCompile(`\b\d{4,}\b`)
	reWhitespace   = regexp.MustCompile(`\s+`)
)

// NormalizeMessage canonicalises an error message so that random IDs,
// timestamps and numbers do not perturb the dedupe signature.
func NormalizeMessage(message string) string {
	s := reISOTimestamp.ReplaceAllString(message, " ")
	s = reUUID.ReplaceAllString(s, " ")
	s = reULID.ReplaceAllString(s, " ")
	s = reLongHex.ReplaceAllString(s, " ")
	s = reLongDigits.ReplaceAllString(s, " ")
	s = strings.ToLower(s)
	s = reWhitespace.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}

// Signature returns sha256 hex of "layer|numeric_code|normalized_message".
func (e BridgeError) Signature() string {
	layer := strings.ToLower(strings.TrimSpace(e.Layer))
	if layer == "" {
		layer = "gateway"
	}
	sum := sha256.Sum256([]byte(layer + "|" + strconv.Itoa(e.NumericCode) + "|" + NormalizeMessage(e.Message)))
	return hex.EncodeToString(sum[:])
}

// DeriveRecoveryID deterministically encodes sha256(session|agent|turn|sig)
// into a 26-character Crockford base32 ULID that ulid.Parse accepts. It can
// be used directly as the upstream prompt_id for B-2 / compact recovery.
func DeriveRecoveryID(sessionID, agentID, failedTurnID, signature string) string {
	if agentID == "" {
		agentID = "main"
	}
	sum := sha256.Sum256([]byte(sessionID + "|" + agentID + "|" + failedTurnID + "|" + signature))
	var id ulid.ULID
	copy(id[:], sum[:16])
	return id.String()
}

// ErrorWhitelistDecision reports whether automatic recovery is allowed for a
// given BridgeError. The second return is a stable reason label.
func ErrorWhitelistDecision(err BridgeError) (bool, string) {
	err = NormalizeBridgeErrorValue(err)
	switch err.Category {
	case CategoryAuthForbidden:
		return false, "auth_forbidden"
	case CategoryQuotaExceeded:
		return false, "quota_exceeded"
	case CategoryPermission:
		return false, "permission"
	case CategoryParamInvalid:
		return false, "param_invalid"
	case CategoryUserHalt:
		return false, "user_halt"
	case CategoryRateLimit:
		return false, "rate_limit"
	case CategoryInternalGateway:
		return false, "internal_gateway"
	case CategoryContextLength:
		return true, "context_length_compact_continue"
	case CategoryTransientNetwork:
		return true, "transient_network"
	case CategoryProcessRestart:
		return true, "process_restart"
	case CategoryAttachmentMissing:
		return true, "attachment_missing"
	case CategoryProviderModel:
		if err.NumericCode == CodeModelNotConfigured || err.NumericCode == CodeModelNotFound {
			return false, "provider_model_not_configured"
		}
		if err.NumericCode == 0 || (err.NumericCode >= 500 && err.NumericCode <= 599) {
			return true, "provider_model_transient"
		}
		return false, "provider_model_unrecoverable"
	case CategoryUnknown:
		return false, "unknown_category"
	default:
		return false, "category_not_whitelisted"
	}
}

// numericCodeBlocklist holds explicit codes that must never be auto-recovered
// even when their category was mislabelled by a caller.
var numericCodeBlocklist = map[int]string{
	CodeAuthProvisioningRequired: "auth_forbidden",
	CodeAuthInvalidToken:         "auth_forbidden",
	CodeAuthExpiredToken:         "auth_forbidden",
	CodeModelNotConfigured:       "provider_model_not_configured",
	CodeModelNotFound:            "provider_model_not_configured",
	CodeForbiddenHTTP:            "permission",
	CodeTenantForbidden:          "permission",
	CodeParamInvalid:             "param_invalid",
	CodeFieldConflict:            "param_invalid",
	CodeInvalidRequest:           "param_invalid",
}

// CheckErrorWhitelist combines the explicit code blocklist with the category
// whitelist. It returns (blocked, reason).
func CheckErrorWhitelist(err BridgeError) (bool, string) {
	err = NormalizeBridgeErrorValue(err)
	if err.NumericCode != 0 {
		if reason, ok := numericCodeBlocklist[err.NumericCode]; ok {
			return true, reason
		}
	}
	if err.HTTPStatus == 401 || err.HTTPStatus == 403 {
		return true, "http_auth_forbidden"
	}
	allowed, reason := ErrorWhitelistDecision(err)
	if !allowed {
		return true, reason
	}
	return false, reason
}

// truncateRunes safely truncates s to at most max runes (never splits a
// UTF-8 code point, in particular never halves a CJK character).
func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max])
}

// runeLen returns the number of Unicode code points in s.
func runeLen(s string) int {
	return len([]rune(s))
}

// nowMs returns t in Unix milliseconds.
func timeToMs(t time.Time) int64 {
	return t.UnixMilli()
}
