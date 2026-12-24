package auditfile

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"k8s.io/klog/v2"
)

// backupName is the name of a compressed backup of the rotation: <name>-<time>.log.gz.
var backupName = regexp.MustCompile(`^.+-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3}\.log\.gz$`)

// Own gives the folder at path to the user uid and the group gid, and fails when path is not a folder.
func Own(path string, uid, gid int) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to read the audit folder: %w", err)
	}

	if !info.IsDir() {
		return fmt.Errorf("the audit folder %s is not a folder", path)
	}

	if err := os.Chown(path, uid, gid); err != nil {
		return fmt.Errorf("failed to give the audit folder %s to %d:%d: %w", path, uid, gid, err)
	}

	klog.InfoS("Gave the audit folder to the user of the apiserver", "folder", path, "uid", uid, "gid", gid)

	return nil
}

// Prune removes the audit files of the folder of the audit file path that changed last more than maxAgeDays ago.
func Prune(path string, maxAgeDays int) error {
	if path == "" || path == "-" {
		return nil
	}

	folder := filepath.Dir(path)

	if maxAgeDays <= 0 {
		klog.V(2).InfoS("The audit files have no max age, so the apiserver keeps each old audit file",
			"folder", folder)

		return nil
	}

	dirEntries, err := os.ReadDir(folder)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to read the audit folder %s: %w", folder, err)
	}

	oldest := time.Now().AddDate(0, 0, -maxAgeDays)

	for _, dirEntry := range dirEntries {
		if err := removeOld(folder, dirEntry, oldest); err != nil {
			return fmt.Errorf("failed to prune the audit folder %s: %w", folder, err)
		}
	}

	return nil
}

// removeOld removes the audit file of dirEntry in folder when it changed last before oldest, and keeps each other file.
func removeOld(folder string, dirEntry fs.DirEntry, oldest time.Time) error {
	name := dirEntry.Name()
	regularFile := dirEntry.Type().IsRegular()
	auditFile := strings.HasSuffix(name, ".log") || backupName.MatchString(name)

	if !regularFile || !auditFile {
		return nil
	}

	info, err := dirEntry.Info()
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to read the audit file %s: %w", name, err)
	}

	if !info.ModTime().Before(oldest) {
		return nil
	}

	file := filepath.Join(folder, name)
	if err := os.Remove(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to remove the old audit file %s: %w", file, err)
	}

	klog.InfoS("Removed an audit file older than the max age", "file", file, "modified", info.ModTime())

	return nil
}
