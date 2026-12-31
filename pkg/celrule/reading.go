package celrule

import (
	"github.com/google/cel-go/common/ast"
)

// Reading tells what an Incident rule reads of an entry.
type Reading int

const (
	// ReadsType is a rule that reads only the type and the selector of an entry, as incident.type == 'NodeFailed'.
	ReadsType Reading = iota

	// ReadsOneIncident is a rule that matches an entry only when one of its incidents alone matches the rule.
	ReadsOneIncident

	// ReadsAggregate is each other rule: it can need more than one incident, or a new incident can stop its match.
	ReadsAggregate
)

// And returns what a && b reads, with r for a and other for b.
func (r Reading) And(other Reading) Reading {
	switch {
	case r == ReadsType:
		return other
	case other == ReadsType:
		return r
	default:
		return ReadsAggregate
	}
}

// Or returns what a || b reads, with r for a and other for b.
func (r Reading) Or(other Reading) Reading {
	return max(r, other)
}

// fieldChain returns the name at the root of the chain of field selections expr and the fields from it, or no root.
func fieldChain(expr ast.Expr) (string, []string) {
	var path []string

	for expr.Kind() == ast.SelectKind {
		path = append([]string{expr.AsSelect().FieldName()}, path...)
		expr = expr.AsSelect().Operand()
	}

	if expr.Kind() != ast.IdentKind || len(path) == 0 {
		return "", nil
	}

	return expr.AsIdent(), path
}
