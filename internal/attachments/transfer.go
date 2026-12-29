package attachments

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/riverqueue/river"
	"github.com/simiooo/kimimi-gateway/internal/jobs"
	"github.com/simiooo/kimimi-gateway/internal/upstream"
	"github.com/uptrace/bun"
)

// UploadOptions carries optional upstream POST /api/v1/files form fields.
type UploadOptions struct {
	DisplayName  string
	ExpiresInSec int64
}

// UpstreamFileClient abstracts upstream POST /api/v1/files so tests can inject
// a fake. The real implementation streams multipart without buffering the
// whole file in memory.
type UpstreamFileClient interface {
	UploadFile(ctx context.Context, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (fileID string, upstreamURL string, expiresAtMs int64, err error)
}

// UpstreamHTTPError is a structured upstream HTTP/envelope failure.
type UpstreamHTTPError struct {
	HTTPStatus int
	Code       int
	Msg        string
	Retryable  bool
}

func (e *UpstreamHTTPError) Error() string {
	return fmt.Sprintf("attachments: upstream /files http=%d code=%d msg=%s", e.HTTPStatus, e.Code, e.Msg)
}

// HTTPUpstreamFileClient is the real UpstreamFileClient over HTTP multipart.
type HTTPUpstreamFileClient struct {
	baseURL    string
	tokens     upstream.TokenProvider
	httpClient *http.Client
}

// NewUpstreamFileClient builds the real upstream /files uploader.
// httpClient defaults to a long-timeout client (10 minutes) so large files are
// not cut off by a normal 30s API timeout.
func NewUpstreamFileClient(baseURL string, tokens upstream.TokenProvider, httpClient *http.Client) *HTTPUpstreamFileClient {
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: DefaultTransferTimeout,
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConnsPerHost: 16,
			},
		}
	}
	return &HTTPUpstreamFileClient{
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		tokens:     tokens,
		httpClient: httpClient,
	}
}

// Close releases idle HTTP connections.
func (c *HTTPUpstreamFileClient) Close() {
	if c != nil && c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

func (c *HTTPUpstreamFileClient) filesEndpoint() string {
	base := strings.TrimRight(strings.TrimSpace(c.baseURL), "/")
	if strings.HasSuffix(base, "/api/v1") {
		return base + "/files"
	}
	return base + "/api/v1/files"
}

// contextReader aborts a streaming copy as soon as the context is cancelled.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func filePartHeader(filename, mimeType string) textproto.MIMEHeader {
	if strings.TrimSpace(filename) == "" {
		filename = "upload.bin"
	}
	filename = strings.ReplaceAll(strings.ReplaceAll(filename, "\r", ""), "\n", "")
	disp := mime.FormatMediaType("form-data", map[string]string{
		"name":     "file",
		"filename": filename,
	})
	if disp == "" {
		disp = `form-data; name="file"; filename="upload.bin"`
	}
	if strings.TrimSpace(mimeType) == "" {
		mimeType = "application/octet-stream"
	}
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", disp)
	h.Set("Content-Type", mimeType)
	return h
}

// UploadFile streams a multipart/form-data body to upstream POST /api/v1/files
// using an io.Pipe so a 200 MiB attachment is never read into memory. The
// upstream expects the file field named "file" and optional text fields "name"
// and "expires_in_sec" (written before the file part for maximum compatibility).
//
// Response contract (reference/kimi-code/packages/agent-core-v2/src/kap/protocol/rest-file.ts):
// uploadFileResponseSchema = fileMetaSchema with data fields
// {id, name, media_type, size, created_at, expires_at?}. The upstream response
// has no URL field, so upstreamURL is synthesized as <base>/api/v1/files/{id}.
//
// HTTP 401 handling: a streaming body cannot be replayed once consumed, so this
// method never blindly retries with a half-consumed pipe. If the token source
// implements upstream.ReloadableTokenProvider and Reload yields a new token, the
// error is marked Retryable=true so the River worker re-runs a fresh stream;
// otherwise it is a non-retryable 401.
func (c *HTTPUpstreamFileClient) UploadFile(ctx context.Context, filename, mimeType string, content io.Reader, size int64, opts UploadOptions) (string, string, int64, error) {
	if c == nil || strings.TrimSpace(c.baseURL) == "" {
		return "", "", 0, &NonRetryableError{Code: CodeInternalError, Msg: "upstream base URL is not configured"}
	}
	if c.tokens == nil {
		return "", "", 0, &NonRetryableError{Code: CodeInternalError, Msg: "upstream token provider is not configured"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if content == nil {
		content = bytes.NewReader(nil)
	}
	token, err := c.tokens.Token()
	if err != nil {
		return "", "", 0, fmt.Errorf("attachments: upstream token: %w", err)
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	contentType := mw.FormDataContentType()
	done := make(chan error, 1)

	go func() {
		werr := func() error {
			if opts.DisplayName != "" {
				if err := mw.WriteField("name", opts.DisplayName); err != nil {
					return err
				}
			}
			if opts.ExpiresInSec > 0 {
				if err := mw.WriteField("expires_in_sec", strconv.FormatInt(opts.ExpiresInSec, 10)); err != nil {
					return err
				}
			}
			part, err := mw.CreatePart(filePartHeader(filename, mimeType))
			if err != nil {
				return err
			}
			if _, err := io.Copy(part, &contextReader{ctx: ctx, r: content}); err != nil {
				return err
			}
			return mw.Close()
		}()
		if werr != nil {
			_ = pw.CloseWithError(werr)
		} else {
			_ = pw.Close()
		}
		done <- werr
	}()

	stopAfter := context.AfterFunc(ctx, func() {
		_ = pr.CloseWithError(ctx.Err())
	})
	defer func() {
		stopAfter()
		_ = pr.Close()
		<-done
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.filesEndpoint(), pr)
	if err != nil {
		return "", "", 0, fmt.Errorf("attachments: build upstream request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	req.ContentLength = -1

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", "", 0, fmt.Errorf("attachments: upstream upload request: %w", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if readErr != nil {
		return "", "", 0, fmt.Errorf("attachments: read upstream response: %w", readErr)
	}

	var env struct {
		Code      int             `json:"code"`
		Msg       string          `json:"msg"`
		Data      json.RawMessage `json:"data"`
		RequestID string          `json:"request_id"`
	}
	parseErr := json.Unmarshal(raw, &env)
	if parseErr != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return "", "", 0, &UpstreamHTTPError{HTTPStatus: resp.StatusCode, Msg: "invalid upstream JSON response", Retryable: true}
	}

	if resp.StatusCode == http.StatusUnauthorized {
		reloaded := false
		if reloader, ok := c.tokens.(upstream.ReloadableTokenProvider); ok {
			if nt, rerr := reloader.Reload(); rerr == nil && nt != "" && nt != token {
				reloaded = true
			}
		}
		return "", "", 0, &UpstreamHTTPError{
			HTTPStatus: resp.StatusCode,
			Code:       env.Code,
			Msg:        firstNonEmpty(env.Msg, "upstream unauthorized"),
			Retryable:  reloaded,
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryable := resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests
		return "", "", 0, &UpstreamHTTPError{
			HTTPStatus: resp.StatusCode,
			Code:       env.Code,
			Msg:        firstNonEmpty(env.Msg, resp.Status),
			Retryable:  retryable,
		}
	}
	if env.Code != 0 {
		retryable := env.Code >= 50000
		return "", "", 0, &UpstreamHTTPError{
			HTTPStatus: resp.StatusCode,
			Code:       env.Code,
			Msg:        firstNonEmpty(env.Msg, "upstream error"),
			Retryable:  retryable,
		}
	}
	var meta struct {
		ID        string  `json:"id"`
		Name      string  `json:"name"`
		MediaType string  `json:"media_type"`
		Size      int64   `json:"size"`
		CreatedAt string  `json:"created_at"`
		ExpiresAt *string `json:"expires_at"`
	}
	if len(env.Data) > 0 && string(env.Data) != "null" {
		if err := json.Unmarshal(env.Data, &meta); err != nil {
			return "", "", 0, &UpstreamHTTPError{HTTPStatus: resp.StatusCode, Msg: "invalid upstream data payload", Retryable: true}
		}
	}
	if strings.TrimSpace(meta.ID) == "" {
		return "", "", 0, &UpstreamHTTPError{HTTPStatus: resp.StatusCode, Code: env.Code, Msg: "upstream response missing file id", Retryable: false}
	}
	var expiresAtMs int64
	if meta.ExpiresAt != nil && strings.TrimSpace(*meta.ExpiresAt) != "" {
		if t, perr := time.Parse(time.RFC3339Nano, strings.TrimSpace(*meta.ExpiresAt)); perr == nil {
			expiresAtMs = t.UnixMilli()
		}
	}
	upstreamURL := c.filesEndpoint() + "/" + url.PathEscape(meta.ID)
	return meta.ID, upstreamURL, expiresAtMs, nil
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func classifyTransferError(err error) (retryable bool, code int, msg string, nonRetryable *NonRetryableError) {
	var nre *NonRetryableError
	if errors.As(err, &nre) {
		code = nre.Code
		if code == 0 {
			code = CodeInternalError
		}
		return false, code, nre.Error(), nre
	}
	var uhe *UpstreamHTTPError
	if errors.As(err, &uhe) {
		code = uhe.Code
		if code == 0 {
			code = uhe.HTTPStatus
		}
		if code == 0 {
			code = CodeHostUnavailable
		}
		return uhe.Retryable, code, firstNonEmpty(uhe.Msg, uhe.Error()), nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true, CodeHostUnavailable, err.Error(), nil
	}
	var ne interface{ Timeout() bool }
	if errors.As(err, &ne) && ne.Timeout() {
		return true, CodeHostUnavailable, err.Error(), nil
	}
	// Network/transport errors and anything unexpected are retried by River.
	return true, CodeHostUnavailable, err.Error(), nil
}

// TransferToUpstream transfers the Gateway-local original to upstream /files
// and generates a thumbnail for images.
//
// State rules:
//   - receiving rows are skipped (upload not complete);
//   - ready_upstream with a valid non-expiring upstream_file_id returns nil
//     without contacting upstream (idempotent);
//   - ready_local, failed, transferring and expiring ready_upstream rows are
//     transferred (state CAS'd to transferring first);
//   - retryable failures (network/timeout/5xx/429) put the row back into
//     ready_local with error_code/error_msg and return the error so River
//     retries;
//   - non-retryable 4xx/configuration failures mark the row failed and return
//     *NonRetryableError (the River worker wraps it in river.JobCancel).
func (s *Service) TransferToUpstream(ctx context.Context, clientFileID string) error {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return &NonRetryableError{Code: CodeValidationFailed, Msg: err.Error(), Err: err}
	}
	unlock := s.locks.Lock(clientFileID)
	defer unlock()
	return s.transferLocked(ctx, clientFileID, 0)
}

func (s *Service) transferToUpstreamEpoch(ctx context.Context, clientFileID string, jobEpoch int64) error {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return &NonRetryableError{Code: CodeValidationFailed, Msg: err.Error(), Err: err}
	}
	unlock := s.locks.Lock(clientFileID)
	defer unlock()
	return s.transferLocked(ctx, clientFileID, jobEpoch)
}

// transferLocked assumes the per-client_file_id keyed mutex is held.
func (s *Service) transferLocked(ctx context.Context, clientFileID string, jobEpoch int64) error {
	row, err := s.getAttachment(ctx, clientFileID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return &NonRetryableError{Code: CodeAttachmentNotFound, Msg: "attachment not found", Err: err}
		}
		return err
	}
	if jobEpoch > 0 && row.UploadEpoch != jobEpoch {
		return nil // stale job from an older epoch
	}
	if row.UploadState == StateReceiving {
		return nil
	}
	now := s.now()
	if row.UploadState == StateReadyUpstream && row.UpstreamFileID != nil &&
		strings.TrimSpace(*row.UpstreamFileID) != "" && !s.IsExpiring(row, now) {
		return nil
	}
	switch row.UploadState {
	case StateReadyLocal, StateReadyUpstream, StateTransferring, StateFailed:
	default:
		return nil
	}

	nowMs := s.nowMs()
	res, uerr := s.st.Bun().ExecContext(ctx,
		`UPDATE gateway_attachments SET upload_state = ?, error_code = NULL, error_msg = NULL, updated_at_ms = ?
		 WHERE client_file_id = ? AND upload_state = ?`,
		StateTransferring, nowMs, clientFileID, row.UploadState)
	if uerr != nil {
		return fmt.Errorf("attachments: mark transferring: %w", uerr)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		latest, lerr := s.getAttachment(ctx, clientFileID)
		if lerr == nil {
			if latest.UploadState == StateReadyUpstream && latest.UpstreamFileID != nil &&
				strings.TrimSpace(*latest.UpstreamFileID) != "" && !s.IsExpiring(latest, s.now()) {
				return nil
			}
			if latest.UploadState == StateReceiving {
				return nil
			}
			if latest.UploadState != StateTransferring {
				return fmt.Errorf("attachments: state changed concurrently (%s)", latest.UploadState)
			}
		}
	}
	row.UploadState = StateTransferring

	up := s.upstream
	if up == nil {
		msg := ErrUpstreamNotConfigured.Error()
		_ = s.markFailed(ctx, clientFileID, CodeInternalError, msg)
		return &NonRetryableError{Code: CodeInternalError, Msg: msg, Err: ErrUpstreamNotConfigured}
	}

	abs, perr := s.originalAbsPath(row)
	if perr != nil {
		_ = s.markFailed(ctx, clientFileID, CodeAttachmentNotFound, perr.Error())
		return &NonRetryableError{Code: CodeAttachmentNotFound, Msg: perr.Error(), Err: perr}
	}
	f, oerr := os.Open(abs)
	if oerr != nil {
		_ = s.markFailed(ctx, clientFileID, CodeAttachmentNotFound, "local original missing")
		return &NonRetryableError{Code: CodeAttachmentNotFound, Msg: "local original missing", Err: errors.Join(ErrLocalOriginalGone, oerr)}
	}

	uploadCtx, cancel := context.WithTimeout(ctx, s.timeout)
	ttlSec := int64(s.ttl / time.Second)
	fileID, upstreamURL, expiresAt, uploadErr := up.UploadFile(uploadCtx, row.FileName, row.MimeType,
		io.LimitReader(f, row.Size), row.Size, UploadOptions{
			DisplayName:  row.DisplayName(),
			ExpiresInSec: ttlSec,
		})
	cancel()
	_ = f.Close()

	if uploadErr != nil {
		retryable, code, msg, nre := classifyTransferError(uploadErr)
		failNow := s.nowMs()
		if retryable {
			_, _ = s.st.Bun().ExecContext(context.WithoutCancel(ctx),
				`UPDATE gateway_attachments SET upload_state = ?, error_code = ?, error_msg = ?, updated_at_ms = ?
				 WHERE client_file_id = ?`,
				StateReadyLocal, code, msg, failNow, clientFileID)
			return fmt.Errorf("attachments: transfer %s: %w", clientFileID, uploadErr)
		}
		_, _ = s.st.Bun().ExecContext(context.WithoutCancel(ctx),
			`UPDATE gateway_attachments SET upload_state = ?, error_code = ?, error_msg = ?, updated_at_ms = ?
			 WHERE client_file_id = ?`,
			StateFailed, code, msg, failNow, clientFileID)
		if nre != nil {
			return nre
		}
		return &NonRetryableError{Code: code, Msg: msg, Err: uploadErr}
	}

	doneNow := s.now()
	doneMs := doneNow.UnixMilli()
	if expiresAt <= 0 && ttlSec > 0 {
		// Upstream data.expires_at is optional; when omitted compute from the
		// requested expires_in_sec TTL so local expiry checks stay accurate.
		expiresAt = doneNow.Add(time.Duration(ttlSec) * time.Second).UnixMilli()
	}
	var expiresPtr *int64
	if expiresAt > 0 {
		v := expiresAt
		expiresPtr = &v
	}

	var thumbPtr *string
	if row.Kind == KindImage {
		if rel, terr := s.generateThumbForRow(row); terr == nil && rel != "" {
			thumbPtr = &rel
		} else {
			if terr != nil {
				s.logger.WarnContext(ctx, "attachments: thumbnail generation skipped",
					"client_file_id", clientFileID, "error", terr)
			}
			if row.ThumbPath != nil && strings.TrimSpace(*row.ThumbPath) != "" {
				if abs, aerr := s.thumbAbsPath(*row.ThumbPath); aerr == nil {
					if _, serr := os.Stat(abs); serr == nil {
						thumbPtr = row.ThumbPath
					}
				}
			}
		}
	}

	txErr := s.st.Bun().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`UPDATE gateway_attachments SET upload_state = ?, upstream_file_id = ?, upstream_url = ?,
				expires_at_ms = ?, thumb_path = ?, error_code = NULL, error_msg = NULL,
				updated_at_ms = ?, last_access_at_ms = ?
			 WHERE client_file_id = ?`,
			StateReadyUpstream, fileID, upstreamURL, nullableInt64(expiresPtr), nullableString(thumbPtr),
			doneMs, doneMs, clientFileID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO attachment_file_aliases (file_id, client_file_id, created_at_ms)
			 VALUES (?, ?, ?)
			 ON CONFLICT (file_id) DO UPDATE SET client_file_id = EXCLUDED.client_file_id, created_at_ms = EXCLUDED.created_at_ms`,
			fileID, clientFileID, doneMs); err != nil {
			return err
		}
		return nil
	})
	if txErr != nil {
		return fmt.Errorf("attachments: persist upstream transfer: %w", txErr)
	}
	return nil
}

func (s *Service) markFailed(ctx context.Context, clientFileID string, code int, msg string) error {
	_, err := s.st.Bun().ExecContext(context.WithoutCancel(ctx),
		`UPDATE gateway_attachments SET upload_state = ?, error_code = ?, error_msg = ?, updated_at_ms = ?
		 WHERE client_file_id = ?`,
		StateFailed, code, msg, s.nowMs(), clientFileID)
	return err
}

// UploadWorker is the River worker for jobs.AttachmentUploadArgs.
type UploadWorker struct {
	river.WorkerDefaults[jobs.AttachmentUploadArgs]
	Svc *Service
}

var _ river.Worker[jobs.AttachmentUploadArgs] = (*UploadWorker)(nil)

// Work runs TransferToUpstream for the job's client_file_id / upload_epoch.
// Non-retryable errors are wrapped in river.JobCancel so River stops retrying
// immediately; other errors are returned for River's normal retry backoff.
func (w *UploadWorker) Work(ctx context.Context, job *river.Job[jobs.AttachmentUploadArgs]) error {
	if w == nil || w.Svc == nil {
		return river.JobCancel(errors.New("attachments: upload worker not configured"))
	}
	if job == nil {
		return errors.New("attachments: nil upload job")
	}
	err := w.Svc.transferToUpstreamEpoch(ctx, job.Args.ClientFileID, job.Args.UploadEpoch)
	if err == nil {
		return nil
	}
	var nre *NonRetryableError
	if errors.As(err, &nre) {
		return river.JobCancel(err)
	}
	return err
}

// RegisterWorkers registers the attachment_upload worker on the shared
// river.Workers bundle (one-line wiring for cmd/kimi-gateway).
func RegisterWorkers(workers *river.Workers, svc *Service) {
	river.AddWorker(workers, &UploadWorker{Svc: svc})
}

// EnqueueRetransfer bumps upload_epoch and resets the row to ready_local for a
// fresh upstream transfer, then inserts an attachment_upload job when a River
// client is configured. It is used for expiry pre-checks and forced reuploads.
func (s *Service) EnqueueRetransfer(ctx context.Context, clientFileID, reason string) (int64, error) {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return 0, err
	}
	unlock := s.locks.Lock(clientFileID)
	defer unlock()

	newEpoch, err := s.bumpEpochLocked(ctx, clientFileID)
	if err != nil {
		return 0, err
	}
	if rc := s.riverClient(); rc != nil {
		if _, ierr := jobs.InsertAttachmentRiver(ctx, rc, jobs.AttachmentUploadArgs{
			ClientFileID: clientFileID,
			UploadEpoch:  newEpoch,
			Reason:       reason,
		}); ierr != nil {
			return newEpoch, fmt.Errorf("attachments: enqueue retransfer: %w", ierr)
		}
	}
	return newEpoch, nil
}

// bumpEpochLocked increments upload_epoch via CAS and sets upload_state to
// ready_local. Caller must hold the per-client_file_id lock.
func (s *Service) bumpEpochLocked(ctx context.Context, clientFileID string) (int64, error) {
	for attempt := 0; attempt < 4; attempt++ {
		row, err := s.getAttachment(ctx, clientFileID)
		if err != nil {
			return 0, err
		}
		if row.UploadState == StateReceiving {
			return 0, &ValidationError{Reason: "ATTACHMENT_NOT_READY", Message: "attachment upload is not complete"}
		}
		newEpoch := row.UploadEpoch + 1
		res, uerr := s.st.Bun().ExecContext(ctx,
			`UPDATE gateway_attachments SET upload_epoch = ?, upload_state = ?, error_code = NULL,
				error_msg = NULL, updated_at_ms = ?
			 WHERE client_file_id = ? AND upload_epoch = ?`,
			newEpoch, StateReadyLocal, s.nowMs(), clientFileID, row.UploadEpoch)
		if uerr != nil {
			return 0, fmt.Errorf("attachments: bump epoch: %w", uerr)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			return newEpoch, nil
		}
	}
	return 0, fmt.Errorf("attachments: bump epoch concurrent conflict")
}

// reuploadNow synchronously bumps the epoch and transfers the local original
// to upstream, returning the new upstream file_id.
func (s *Service) reuploadNow(ctx context.Context, clientFileID, reason string) (string, error) {
	if err := ValidateClientFileID(clientFileID); err != nil {
		return "", err
	}
	unlock := s.locks.Lock(clientFileID)
	defer unlock()
	newEpoch, err := s.bumpEpochLocked(ctx, clientFileID)
	if err != nil {
		return "", err
	}
	if err := s.transferLocked(ctx, clientFileID, newEpoch); err != nil {
		return "", err
	}
	latest, err := s.getAttachment(ctx, clientFileID)
	if err != nil {
		return "", err
	}
	if latest.UpstreamFileID == nil || strings.TrimSpace(*latest.UpstreamFileID) == "" {
		return "", errors.New("attachments: reupload produced no upstream file id")
	}
	return *latest.UpstreamFileID, nil
}

// lookupClientFileIDByUpstream resolves an upstream file_id (current or
// historical alias) back to the client_file_id owning the local original.
func (s *Service) lookupClientFileIDByUpstream(ctx context.Context, fileID string) (string, error) {
	if strings.TrimSpace(fileID) == "" {
		return "", ErrNotFound
	}
	var cid string
	err := s.st.Bun().QueryRowContext(ctx,
		`SELECT client_file_id FROM attachment_file_aliases WHERE file_id = ?`, fileID).Scan(&cid)
	if err == nil && cid != "" {
		return cid, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	err = s.st.Bun().QueryRowContext(ctx,
		`SELECT client_file_id FROM gateway_attachments WHERE upstream_file_id = ? LIMIT 1`, fileID).Scan(&cid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	return cid, nil
}
