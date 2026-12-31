// Package controller runs ValidationRequest tests in Jobs or runner objects, and records the outcome on each node. The
// successCondition and failureCondition of a test in status.conditions give the outcome of its object, and passIf can
// fail a passed run. A test that cannot run, such as a Pod template, fails, and its result says why.
//
// A reconcile decides, creates test objects, deletes only those of attempts ended in the stored status, then applies
// the status once. Thus each result is durable first. A reconcile on a cached request older than the last controller
// write ends with no API call. The condition Validated follows the phase; its message holds the error of a failed
// reconcile.
//
// A condition change or delete of a test object queues its request; its create does not. A Node delete queues its
// unfinished requests, and a readiness change its NewNode requests.
//
// Requests of a node run in parallel; test groups of one request that share a node run in sequence. An interrupted
// attempt holds its nodes until its object is gone. A changed test of an attempt fails each reconcile. A NewNode
// request tests only nodes that meet its readiness criteria.
package controller
