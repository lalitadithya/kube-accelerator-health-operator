//go:build e2e

// Package controllermanager holds the end-to-end tests of the objects of the controller-manager in the chart: its
// VerticalPodAutoscaler, and the API Priority and Fairness of its clients.
//
// The specs change no policy. The environment installs the recommender of the Vertical Pod Autoscaler and no updater.
// Thus the VerticalPodAutoscaler of the chart gives a recommendation and changes no pod. The chart puts the requests
// of its ServiceAccounts in one priority level, and the lease of the controller-manager in the built-in level
// leader-election.
package controllermanager
