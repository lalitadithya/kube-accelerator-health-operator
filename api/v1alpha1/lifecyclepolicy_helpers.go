package v1alpha1

// RuleName returns the name of a rule of a LifecyclePolicy, as the annotations and the logs give it: new-nodes/racks.
func RuleName(policy, rule string) string {
	return policy + "/" + rule
}
