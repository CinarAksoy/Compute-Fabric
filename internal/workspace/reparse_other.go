//go:build !windows

package workspace

import "os"

func isReparseOrSymlink(path string, info os.FileInfo) (bool, error) {
	if info == nil {
		var err error
		info, err = os.Lstat(path)
		if err != nil {
			return false, err
		}
	}
	return info.Mode()&os.ModeSymlink != 0, nil
}
