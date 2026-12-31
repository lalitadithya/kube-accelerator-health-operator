package auditfile

// The suffixes of the names of the files of the audit folder.
const (
	// logSuffix ends the name of the audit file of a pod: <pod>.log.
	logSuffix = ".log"

	// lockSuffix ends the name of the lock file of the audit file of a pod: <pod>.lock.
	lockSuffix = ".lock"
)
