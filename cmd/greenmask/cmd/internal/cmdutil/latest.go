// Copyright 2026 Greenmask
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cmdutil

import (
	"context"
	"errors"
	"fmt"

	"github.com/greenmaskio/storages"

	cmdInternals "github.com/greenmaskio/greenmask/internal/db/postgres/cmd"
)

var ErrNoDumpFoundInStorage = errors.New("no dumps available in storage")

// LatestDumpId returns the id of the latest finished dump, the one that has metadata.json.
func LatestDumpId(ctx context.Context, st storages.Storager) (string, error) {
	_, dirs, err := st.ListDir(ctx)
	if err != nil {
		return "", fmt.Errorf("cannot list dumps: %w", err)
	}
	var latest string
	for _, dir := range dirs {
		exists, err := dir.Exists(ctx, cmdInternals.MetadataJsonFileName)
		if err != nil {
			return "", fmt.Errorf("cannot check file existence: %w", err)
		}
		if exists && dir.Dirname() > latest {
			latest = dir.Dirname()
		}
	}
	if latest == "" {
		return "", ErrNoDumpFoundInStorage
	}
	return latest, nil
}
