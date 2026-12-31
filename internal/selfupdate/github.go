package selfupdate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

type ReleaseAsset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
}

type Release struct {
	TagName     string         `json:"tag_name"`
	HTMLURL     string         `json:"html_url"`
	Draft       bool           `json:"draft"`
	Prerelease  bool           `json:"prerelease"`
	PublishedAt string         `json:"published_at"`
	Assets      []ReleaseAsset `json:"assets"`
}

type GitHubAPI interface {
	ListReleases(ctx context.Context) ([]Release, error)
	DownloadToFile(ctx context.Context, url, destPath string, maxBytes int64) (string, error)
}

type githubAPI struct {
	baseURL string
	client  *http.Client
}

func NewGitHubAPI(baseURL string, client *http.Client) GitHubAPI {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = "https://api.github.com/repos/simiooo/kimimi-gateway"
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Minute}
	}
	return &githubAPI{baseURL: strings.TrimRight(baseURL, "/"), client: client}
}

func (g *githubAPI) ListReleases(ctx context.Context) ([]Release, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.baseURL+"/releases?per_page=30", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "kimimi-gateway-updater")
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 2048))
		return nil, fmt.Errorf("github releases http %d", resp.StatusCode)
	}
	var out []Release
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func (g *githubAPI) DownloadToFile(ctx context.Context, url, destPath string, maxBytes int64) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "kimimi-gateway-updater")
	resp, err := g.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 2048))
		return "", fmt.Errorf("download http %d", resp.StatusCode)
	}
	if maxBytes <= 0 {
		maxBytes = 256 << 20
	}
	tmp := destPath + ".part"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	w := io.MultiWriter(f, h)
	n, copyErr := io.Copy(w, io.LimitReader(resp.Body, maxBytes+1))
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		return "", copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return "", closeErr
	}
	if n > maxBytes {
		_ = os.Remove(tmp)
		return "", errors.New("download exceeds size limit")
	}
	if err := os.Rename(tmp, destPath); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func parseSHA256Sums(body []byte) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := strings.TrimPrefix(fields[len(fields)-1], "*")
		sum := strings.ToLower(fields[0])
		if len(sum) == 64 {
			out[name] = sum
		}
	}
	return out
}

func findReleaseForTarget(releases []Release, target string) (*Release, string) {
	t := strings.TrimSpace(target)
	if t != "" && !strings.EqualFold(t, "latest") {
		wantTag := t
		if !strings.HasPrefix(wantTag, "v") {
			wantTag = "v" + wantTag
		}
		for i := range releases {
			if releases[i].Draft {
				continue
			}
			if releases[i].TagName == wantTag || releases[i].TagName == t {
				return &releases[i], normalizeVersion(releases[i].TagName)
			}
		}
		return nil, normalizeVersion(t)
	}
	var best *Release
	bestVer := ""
	for i := range releases {
		r := &releases[i]
		if r.Draft || !validVersion(r.TagName) {
			continue
		}
		v := normalizeVersion(r.TagName)
		if best == nil || CompareVersions(v, bestVer) > 0 {
			best = r
			bestVer = v
		}
	}
	return best, bestVer
}
