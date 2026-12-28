package localstate

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
)

func Directory(env, name string) (string, error) {
	dir := os.Getenv(env)
	if dir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		if runtime.GOOS == "windows" && os.Getenv("LOCALAPPDATA") != "" {
			base = os.Getenv("LOCALAPPDATA")
		}
		dir = filepath.Join(base, "ComputeFabric", name)
	}
	if !filepath.IsAbs(dir) {
		return "", errors.New("state directory must be absolute")
	}
	dir = filepath.Clean(dir)
	for p := dir; ; p = filepath.Dir(p) {
		if _, err := os.Stat(filepath.Join(p, ".git")); err == nil {
			return "", errors.New("state must be outside the repository")
		}
		if filepath.Dir(p) == p {
			break
		}
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil || !samePath(dir, resolved) {
		return "", errors.New("state directory must not traverse links")
	}
	if err := protect(dir); err != nil {
		return "", err
	}
	return dir, nil
}

// Write publishes a complete state record only after it has been flushed.
func Write(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return publish(f.Name(), path)
}
