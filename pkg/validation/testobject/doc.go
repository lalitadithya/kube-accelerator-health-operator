// Package testobject builds the test objects of the validation controller: the Job of a test template, and the name of
// the test object of an attempt.
//
// A Job runs once on its node, with no retry and no TTL, and its deadline is the timeout of the test. Its pod
// tolerates each NoExecute taint, and gets the priority class of the request. Each test object and Job pod has the
// label of a test object: the cache selects it, and the drain skips a test pod. The name of a test object is
// <request>-<group>-<attempt>, with a hash when it is longer than a DNS-1123 label.
package testobject
