// Package service is the IncidentServiceV1 gRPC API of the apiserver.
//
// The interceptors run first: the call limit, authentication, authorization, validation and the rate limits. Report
// applies the override rules, and checks the result again with no Role check. Then it runs processIncidents while the
// history creates the IncidentReports of the call together, until historyWait after the write. processIncidents runs
// these steps:
//
//  1. Maps hold the resolves by reason, and the impacts by entry type and field manager.
//
//  2. A loop skips INFO and dry runs, and adds the other impacts to a map.
//
//  3. The live read gets the Incident. With none, a call that opens nothing ends; else an empty one is used.
//
//  4. A loop applies the resolves to each live entry. A RESOLVED of a device ends a node-entry impact only when no
//     device entry has an open impact. Then the loop adds the impacts of the call by key, unless no rule selects the
//     merged entry.
//
//  5. The write checks refuse a deleted Incident, another ladder for a stored impact, a RESOLVED for an open impact
//     with tests, and more than 8 impacts.
//
//  6. With no change, the call writes nothing. Else the service creates the Incident when needed, and applies each
//     changed manager.
//
// Another ladder of a stored impact replies InvalidArgument, and the end of a call replies its code. Other errors, also
// a lost race, reply Unavailable: the caller sends the call again.
package service
