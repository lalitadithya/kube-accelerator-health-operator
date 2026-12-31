package framework

// Pool selects the nodes of a test.
type Pool int

const (
	// KWOK selects the fake nodes of KWOK. Their pods do not run: KWOK sets their status.
	KWOK Pool = iota

	// Real selects the real worker nodes of the cluster. Their pods run.
	Real
)

// String returns the name of the pool.
func (p Pool) String() string {
	if p == Real {
		return "real"
	}

	return "KWOK"
}
