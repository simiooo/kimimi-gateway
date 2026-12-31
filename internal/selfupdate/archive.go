package selfupdate

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

func binaryNameFor(goos string) string {
	if goos == "windows" {
		return "kimimi-gateway.exe"
	}
	return "kimimi-gateway"
}

func archiveAssetName(ver, goos, goarch string) string {
	return fmt.Sprintf("kimimi-gateway_%s_%s_%s.tar.gz", normalizeVersion(ver), goos, goarch)
}

func extractBinaryFromTarGz(archivePath, wantBinName, destPath string) error {
	if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
		return err
	}
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	const maxBinaryBytes = 200 << 20
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		clean := path.Clean(hdr.Name)
		if strings.HasPrefix(clean, "..") || path.IsAbs(clean) {
			continue
		}
		if path.Base(clean) != wantBinName {
			continue
		}
		tmp := destPath + ".tmp"
		out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
		if err != nil {
			return err
		}
		n, copyErr := io.Copy(out, io.LimitReader(tr, maxBinaryBytes+1))
		closeErr := out.Close()
		if copyErr != nil || closeErr != nil || n == 0 || n > maxBinaryBytes {
			_ = os.Remove(tmp)
			return errors.New("extract binary failed or exceeds size limit")
		}
		_ = os.Chmod(tmp, 0o755)
		return os.Rename(tmp, destPath)
	}
	return fmt.Errorf("binary %s not found in archive", wantBinName)
}

func runBinaryVersion(ctx context.Context, binPath string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, binPath, "version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("version probe failed: %w", err)
	}
	return normalizeVersion(string(out)), nil
}

func copyFilePerm(src, dst string, perm os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	tmp := dst + ".copy-" + randomHex(3)
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmp)
		return errors.New("copy binary failed")
	}
	_ = os.Chmod(tmp, perm)
	return os.Rename(tmp, dst)
}

func versionDir(stateDir, ver string) string {
	return filepath.Join(stateDir, "versions", normalizeVersion(ver))
}

func versionBinaryPath(stateDir, ver string) string {
	return filepath.Join(versionDir(stateDir, ver), binaryNameFor(runtime.GOOS))
}
