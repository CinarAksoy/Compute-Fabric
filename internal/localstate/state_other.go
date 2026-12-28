//go:build !windows

package localstate

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func LockIdentity(certificate []byte) (func(), error) {
	digest := sha256.Sum256(certificate)
	dir, err := os.UserConfigDir()
	if err != nil {
		return nil, err
	}
	dir = filepath.Join(dir, "ComputeFabric", "locks", hex.EncodeToString(digest[:]))
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return Lock(dir)
}

func samePath(a, b string) bool { return a == b }
func protect(path string) error { return os.Chmod(path, 0700) }
func publish(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(to))
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
func Lock(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, "identity.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return func() { f.Close() }, nil
}
