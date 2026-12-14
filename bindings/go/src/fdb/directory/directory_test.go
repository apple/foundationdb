/*
 * directory_test.go
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// FoundationDB Go Directory Layer

package directory

import (
	"testing"
)

// The partition check in moveTo happens before any database access, so these
// cases need no transactor.
func TestMoveToShorterPathThanPartition(t *testing.T) {
	// A slice with spare capacity whose hidden elements match the partition path.
	stale := []string{"org", "tenant"}[:1]

	cases := []struct {
		name            string
		partitionPath   []string
		newAbsolutePath []string
	}{
		{"root", []string{"p"}, nil},
		{"empty", []string{"p"}, []string{}},
		{"shorter", []string{"org", "tenant"}, []string{"users"}},
		{"spare capacity", []string{"org", "tenant"}, stale},
	}

	for _, c := range cases {
		dirPath := append(append([]string{}, c.partitionPath...), "child")

		dirSubspace := directorySubspace{dl: directoryLayer{path: c.partitionPath}, path: dirPath}
		if _, err := dirSubspace.MoveTo(nil, c.newAbsolutePath); err == nil || err.Error() != "cannot move between partitions" {
			t.Errorf("%s: directorySubspace.MoveTo(%q) returned error %v, expected \"cannot move between partitions\"", c.name, c.newAbsolutePath, err)
		}

		partition := directoryPartition{
			directoryLayer:       directoryLayer{path: dirPath},
			parentDirectoryLayer: directoryLayer{path: c.partitionPath},
		}
		if _, err := partition.MoveTo(nil, c.newAbsolutePath); err == nil || err.Error() != "cannot move between partitions" {
			t.Errorf("%s: directoryPartition.MoveTo(%q) returned error %v, expected \"cannot move between partitions\"", c.name, c.newAbsolutePath, err)
		}
	}
}
