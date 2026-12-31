/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package xelon

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"
)

var errMembershipWriting = errors.New("XKS worker pool membership is unavailable while a write is in flight")
var errMembershipSuperseded = errors.New("XKS worker pool membership read was superseded")

// membershipObservation holds an immutable, validated pool snapshot or a read
// error. Each is reusable for one configured scan interval after retrieval,
// except for membership misses while a worker has no LocalVMID.
// DRA and CSI readiness checks may precede Refresh, and asynchronous deletion
// may query membership between evaluations, so Refresh alone cannot bound age.
// A read's completion channel also identifies the only read allowed to publish.
// Superseding a read wakes its waiters without waiting for the old network call.
// The mutex is never held across network I/O or acquisition of mutationMu.
type membershipObservation struct {
	mu       sync.Mutex
	maxAge   time.Duration
	snapshot *poolSnapshot
	err      error
	expires  time.Time
	readDone chan struct{}
	writing  bool
	revision uint64
}

func (observation *membershipObservation) cancelReadLocked() {
	if observation.readDone != nil {
		close(observation.readDone)
		observation.readDone = nil
	}
}

func (observation *membershipObservation) beginReadLocked() chan struct{} {
	observation.cancelReadLocked()
	if observation.writing {
		return nil
	}
	observation.readDone = make(chan struct{})
	return observation.readDone
}

func (observation *membershipObservation) beginRead() chan struct{} {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	return observation.beginReadLocked()
}

func (observation *membershipObservation) replaceLocked(snapshot *poolSnapshot, err error) {
	observation.cancelReadLocked()
	observation.snapshot = snapshot
	observation.err = err
	observation.expires = time.Now().Add(observation.maxAge)
	observation.revision++
}

func (observation *membershipObservation) finishRead(read chan struct{}, snapshot *poolSnapshot, err error) bool {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	if read == nil || read != observation.readDone {
		return false
	}
	observation.replaceLocked(snapshot, err)
	return true
}

// initialize publishes the constructor's validated snapshot before the provider
// becomes visible to callers.
func (observation *membershipObservation) initialize(snapshot *poolSnapshot) {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	observation.replaceLocked(snapshot, nil)
}

func (observation *membershipObservation) publicationRevision() uint64 {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	return observation.revision
}

// confirmMutation fences reads overlapping a confirmed mutation. If another
// observation was published during the reconciliation GET, that observation
// may reflect later external changes. Keep it if it agrees on membership and
// worker count (or reports an error). Conflicting valid observations require
// a new live read.
func (observation *membershipObservation) confirmMutation(snapshot *poolSnapshot, revision uint64) {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	if revision == observation.revision {
		observation.replaceLocked(snapshot, nil)
		return
	}
	observation.cancelReadLocked()
	if observation.snapshot != nil && (!maps.Equal(observation.snapshot.workersByLocalID, snapshot.workersByLocalID) ||
		len(observation.snapshot.workersByID) != len(snapshot.workersByID)) {
		observation.expires = time.Time{}
	}
}

func (observation *membershipObservation) beginWrite() {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	observation.writing = true
	observation.replaceLocked(nil, errMembershipWriting)
}

func (observation *membershipObservation) endWrite() {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	observation.writing = false
	// A read during the write may have seen the pre-write pool. Require a
	// new observation; reads can proceed independently during reconciliation.
	observation.expires = time.Time{}
}

func (group *NodeGroup) membershipSnapshot(localVMID string) (*poolSnapshot, error) {
	observation := &group.membership
	observation.mu.Lock()
	// A publication during this lookup also satisfies an identity refresh.
	revision := observation.revision
	for {
		if observation.writing || (time.Now().Before(observation.expires) &&
			(revision != observation.revision || !observation.snapshot.needsIdentityRefresh(localVMID))) {
			snapshot, err := observation.snapshot, observation.err
			observation.mu.Unlock()
			return snapshot, err
		}
		if read := observation.readDone; read != nil {
			observation.mu.Unlock()
			<-read
			observation.mu.Lock()
			continue
		}
		read := observation.beginReadLocked()
		observation.mu.Unlock()
		snapshot, err := group.fetchPublicSnapshot(context.Background())
		if observation.finishRead(read, snapshot, err) {
			return snapshot, err
		}
		// The read was superseded by Refresh or a mutation while it was
		// in flight. Inspect the new state instead of returning its result.
		observation.mu.Lock()
	}
}

// A Created worker without a LocalVMID may acquire its identity and register
// before the next Refresh. A miss in such an observation needs a live read
// so pre-Refresh DRA readiness checks can recognize the new worker.
func (snapshot *poolSnapshot) needsIdentityRefresh(localVMID string) bool {
	if snapshot == nil || len(snapshot.workersByID) == len(snapshot.workersByLocalID) {
		return false
	}
	_, found := snapshot.workersByLocalID[localVMID]
	return !found
}

// observePreflight always returns its own live validation result to the mutation
// path. Publishing also corrects membership when a validated preflight rejects
// a write (for example, because an externally removed worker is absent).
func (group *NodeGroup) observePreflight() (*poolSnapshot, error) {
	read := group.membership.beginRead()
	snapshot, err := group.fetchPublicSnapshot(context.Background())
	group.membership.finishRead(read, snapshot, err)
	return snapshot, err
}

func (group *NodeGroup) refreshMembership() error {
	observation := &group.membership
	observation.mu.Lock()
	read := observation.beginReadLocked()
	revision := observation.revision
	observation.mu.Unlock()
	snapshot, err := group.fetchPublicSnapshot(context.Background())
	if observation.finishRead(read, snapshot, err) || err != nil {
		return err
	}
	// A superseded Refresh requires an observation published since it
	// began, even if the previous observation has not yet expired.
	observation.mu.Lock()
	defer observation.mu.Unlock()
	if observation.writing || (revision != observation.revision && time.Now().Before(observation.expires)) {
		return observation.err
	}
	return errMembershipSuperseded
}
