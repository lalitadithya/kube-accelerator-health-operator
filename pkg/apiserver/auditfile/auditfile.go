package auditfile

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
)

// backupName matches a backup of the rotation, <name>-<time>.log with .gz when compressed, with <name> in group 1.
var backupName = regexp.MustCompile(`^(.+)-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3}\.log(\.gz)?$`)

// The suffixes of the names of the files of the audit folder.
const (
	// logSuffix ends the name of the audit file of a pod: <pod>.log.
	logSuffix = ".log"

	// lockSuffix ends the name of the lock file of the audit file of a pod: <pod>.lock.
	lockSuffix = ".lock"
)

var (
	// heldMu guards held.
	heldMu sync.Mutex

	// held are the lock files of the audit files of the process, by audit file: open until the process ends.
	held = map[string]*os.File{}
)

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

// Lock holds the lock of the audit file path until the process ends, so that Prune of another pod keeps its files.
func Lock(path string) error {
	if path == "" || path == "-" {
		return nil
	}

	heldMu.Lock()
	defer heldMu.Unlock()

	if _, found := held[path]; found {
		return nil
	}

	lockFile := strings.TrimSuffix(path, logSuffix) + lockSuffix

	file, err := os.OpenFile(lockFile, os.O_CREATE|os.O_RDONLY, 0o600)
	if err != nil {
		return fmt.Errorf("failed to open the lock of the audit file %s: %w", path, err)
	}

	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lockErr := fmt.Errorf("failed to lock the audit file %s: %w", path, err)
		if errors.Is(err, unix.EWOULDBLOCK) {
			lockErr = fmt.Errorf("another process writes the audit file %s: each pod needs a file of its own", path)
		}

		return errors.Join(lockErr, file.Close())
	}

	held[path] = file

	return nil
}

// PruneEvery runs Prune after each period until ctx ends, and logs each failure: the start runs Prune before it.
func PruneEvery(ctx context.Context, path string, maxAgeDays int, period time.Duration) {
	pruneAndContinue := func(context.Context) (bool, error) {
		if err := Prune(path, maxAgeDays); err != nil {
			klog.ErrorS(err, "Failed to remove the old audit files")
		}

		return false, nil
	}

	if err := wait.PollUntilContextCancel(ctx, period, false, pruneAndContinue); err != nil {
		klog.V(4).InfoS("Stopped the removals of the old audit files", "reason", err)
	}
}

// Prune removes the audit files and the lock files of the gone pods of the folder of path older than maxAgeDays.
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

	if err := removeGone(folder, dirEntries, time.Now().AddDate(0, 0, -maxAgeDays)); err != nil {
		return fmt.Errorf("failed to prune the audit folder %s: %w", folder, err)
	}

	return nil
}

// removeGone removes the audit files of the gone pods of dirEntries older than oldest, and then their lock files.
func removeGone(folder string, dirEntries []fs.DirEntry, oldest time.Time) error {
	keptPods := sets.New[string]()

	for _, dirEntry := range dirEntries {
		pod, kept, err := removeOld(folder, dirEntry, oldest)
		if err != nil {
			return err
		}

		if kept {
			keptPods.Insert(pod)
		}
	}

	for _, dirEntry := range dirEntries {
		if err := removeLock(folder, dirEntry, oldest, keptPods); err != nil {
			return err
		}
	}

	return nil
}

// removeOld removes the audit file of dirEntry of a gone pod older than oldest, or returns the pod of a kept file.
func removeOld(folder string, dirEntry fs.DirEntry, oldest time.Time) (string, bool, error) {
	name := dirEntry.Name()

	pod, auditName := podOf(name)

	isAuditFile := auditName && dirEntry.Type().IsRegular()
	if !isAuditFile {
		return "", false, nil
	}

	info, err := dirEntry.Info()
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}

	if err != nil {
		return "", false, fmt.Errorf("failed to read the audit file %s: %w", name, err)
	}

	if !info.ModTime().Before(oldest) {
		return pod, true, nil
	}

	podRuns, err := lockHeld(filepath.Join(folder, pod+lockSuffix))
	if err != nil {
		return "", false, err
	}

	if podRuns {
		return pod, true, nil
	}

	file := filepath.Join(folder, name)
	if err := removeFile(file); err != nil {
		return "", false, err
	}

	klog.InfoS("Removed an audit file of a gone pod older than the max age", "file", file, "modified", info.ModTime())

	return "", false, nil
}

// removeLock removes the lock file of dirEntry older than oldest of a gone pod with no audit file in keptPods.
func removeLock(folder string, dirEntry fs.DirEntry, oldest time.Time, keptPods sets.Set[string]) error {
	pod, lockName := strings.CutSuffix(dirEntry.Name(), lockSuffix)

	isGoneLock := lockName && dirEntry.Type().IsRegular() && !keptPods.Has(pod)
	if !isGoneLock {
		return nil
	}

	info, err := dirEntry.Info()
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to read the lock file %s: %w", dirEntry.Name(), err)
	}

	if !info.ModTime().Before(oldest) {
		return nil
	}

	lockFile := filepath.Join(folder, dirEntry.Name())

	podRuns, err := lockHeld(lockFile)
	if err != nil {
		return err
	}

	if podRuns {
		return nil
	}

	return removeFile(lockFile)
}

// removeFile removes file, and succeeds when file is already gone.
func removeFile(file string) error {
	if err := os.Remove(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to remove the file %s: %w", file, err)
	}

	return nil
}

// podOf returns the pod of the audit file name, <pod>.log or a backup of it, and false for another file.
func podOf(name string) (string, bool) {
	if match := backupName.FindStringSubmatch(name); match != nil {
		return match[1], true
	}

	return strings.CutSuffix(name, logSuffix)
}

// lockHeld reports whether a process holds the lock file: the pod of the lock runs. No lock file gives false.
func lockHeld(lockFile string) (bool, error) {
	file, err := os.Open(lockFile)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to open the lock file %s: %w", lockFile, err)
	}

	defer func() {
		if err := file.Close(); err != nil {
			klog.V(4).InfoS("Failed to close a lock file", "file", lockFile, "err", err)
		}
	}()

	err = unix.Flock(int(file.Fd()), unix.LOCK_SH|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return true, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to test the lock file %s: %w", lockFile, err)
	}

	return false, nil
}
