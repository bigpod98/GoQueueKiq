// Package backendtest is the conformance suite for backend implementations.
// Every backend must pass Run; times are passed explicitly, so the suite
// controls the clock.
package backendtest

import (
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
)

// Factory returns an empty backend. The suite closes it.
type Factory func(t *testing.T) backend.Backend

// t0 is millisecond-aligned because backends may store milliseconds.
var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// Run runs every conformance test against backends from factory.
func Run(t *testing.T, factory Factory) {
	tests := map[string]func(*testing.T, backend.Backend){
		"ReplayTransitions":           testReplayTransitions,
		"OperationReplay":             testOperationReplay,
		"ReceiptBacklog":              testReceiptBacklog,
		"EnqueueGet":                  testEnqueueGet,
		"OpaqueArgs":                  testOpaqueArgs,
		"UniqueKey":                   testUniqueKey,
		"ClaimOrder":                  testClaimOrder,
		"ClaimOrderAfterCancellation": testClaimOrderAfterCancellation,
		"TimestampOrder":              testTimestampOrder,
		"NegativeTimes":               testNegativeTimestampTransitions,
		"Requirements":                testRequirements,
		"Heartbeat":                   testHeartbeat,
		"ReorderedHeartbeats":         testReorderedHeartbeats,
		"HeartbeatNewLease":           testHeartbeatNewLease,
		"Complete":                    testComplete,
		"CancelComplete":              testCancelComplete,
		"FailRetry":                   testFailRetry,
		"FailPermanent":               testFailPermanent,
		"Defer":                       testDefer,
		"DeferCancel":                 testDeferCancel,
		"Cancel":                      testCancel,
		"ExpireLeases":                testExpireLeases,
		"Prune":                       testPrune,
		"PruneRetriedJobs":            testPruneRetriedJobs,
		"Retry":                       testRetry,
		"Delete":                      testDelete,
		"List":                        testList,
		"CursorBoundaries":            testCursorBoundaries,
		"ListByteBudget":              testListByteBudget,
		"WorkerPresenceRestoration":   testWorkerPresenceRestoration,
		"QueuesStats":                 testQueuesStats,
		"ConcurrentStats":             testConcurrentStats,
		"ConcurrentQueues":            testConcurrentQueues,
		"Workers":                     testWorkers,
		"WorkerHeartbeats":            testWorkerHeartbeats,
		"WorkerMaintenance":           testWorkerMaintenance,
		"ConcurrentWorkerMaintenance": testConcurrentWorkerMaintenance,
		"ConcurrentClaims":            testConcurrentClaims,
		"LeaseDeadline":               testLeaseDeadline,
		"LeaseJobExistence":           testLeaseJobExistence,
		"ReportReplay":                testReportReplay,
		"ExpiredReports":              testExpiredReports,
		"ManualRetryFence":            testManualRetryFence,
		"ExpiryCounters":              testExpiryCounters,
		"DeferCounters":               testDeferCounters,
		"UniqueLookupRace":            testUniqueLookupRace,
		"UniqueKeyCancel":             testUniqueKeyCancel,
		"ClaimPastIncompatible":       testClaimPastIncompatible,
		"ConcurrentRequirementClaims": testConcurrentRequirementClaims,
		"ListQueueStates":             testListQueueStates,
		"Schedules":                   testSchedules,
		"ConcurrentOccurrence":        testConcurrentOccurrence,
		"QueuePause":                  testQueuePause,
		"QueueNamesRetained":          testQueueNamesRetained,
		"PausePreservesJobs":          testPausePreservesJobs,
		"PauseActiveLeases":           testPauseActiveLeases,
		"ConcurrentPauseClaims":       testConcurrentPauseClaims,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			b := factory(t)
			t.Cleanup(func() { _ = b.Close() })
			test(t, b)
		})
	}
}
