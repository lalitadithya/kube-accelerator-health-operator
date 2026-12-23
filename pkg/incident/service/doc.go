// Package service is the IncidentServiceV1 gRPC API of the apiserver.
//
// The interceptors run first: the call limit, authentication, authorization, validation and the rate limits. Report
// applies the override rules, and checks the result again with no Role check. Then it runs processIncidents while the
// history, when it is on, creates an IncidentReport for each incident. processIncidents runs these steps:
//
//  1. Local maps hold the resolves by reason, and the impacts by entry type and field manager.
//
//  2. A loop skips INFO and dry runs (shouldSkip), and adds each other impact to a map.
//
//  3. The live read gets the Incident, or an empty one in memory.
//
//  4. A loop applies the resolves to each live entry. A RESOLVED of a device ends a node-entry impact only when no
//     device entry has its fault open. Then the loop adds the impacts of the call by key, unless no rule selects the
//     merged entry (shouldSkipEntry logs the drop).
//
//  5. The write checks refuse a deleted Incident, another ladder for a stored impact, a RESOLVED for an open impact
//     with tests, and more than 8 impacts.
//
//  6. With no change, the call writes nothing. Else the service creates the Incident when necessary, and applies each
//     changed manager once.
//
// The ladder of an impact, open or resolved, cannot change: another ladder replies InvalidArgument. Each other error,
// also a lost race, replies Unavailable: the caller sends the call again. A rule that fails at the start stops the
// service.
package service
