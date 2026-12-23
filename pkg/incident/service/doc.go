// Package service is the IncidentServiceV1 gRPC API of the apiserver.
//
// The interceptors run first: authentication, authorization, validation, and the primary and secondary limits. Report
// starts the history, runs processIncidents, and waits for the history. The history creates an IncidentReport for each
// incident when it is on. processIncidents runs these steps:
//
//  1. Local maps hold the call: the resolved map, by reason, and one map of the entry types, by field manager.
//
//  2. A loop skips and logs INFO and dry runs (shouldSkip), and adds each other impact to a map.
//
//  3. The live read gets the Incident, or an empty one in memory.
//
//  4. A loop resolves the impacts of the resolved map in each live entry. A RESOLVED of a device ends a node-entry
//     impact only when no device entry has its fault open. Then the loop adds the impacts of the call by key, unless
//     no rule selects the merged entry (shouldSkipEntry, which logs the drop).
//
//  5. The write checks refuse a deleted Incident, another ladder for a stored impact, a RESOLVED for an open impact
//     with tests, and more than 8 impacts.
//
//  6. With no change, the call writes nothing. Else the service creates the Incident, which its Node owns, when
//     necessary, and applies each changed manager once.
//
// The ladder of an impact, open or resolved, cannot change: another ladder replies InvalidArgument. Each other error
// replies Unavailable, also a lost race: the caller sends the call again. A rule that fails to evaluate at the start
// stops the service.
package service
