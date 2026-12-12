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
	"path"
	"strings"
	"testing"

	"github.com/greenmaskio/storages/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cmdInternals "github.com/greenmaskio/greenmask/internal/db/postgres/cmd"
)

func TestLatestDumpId(t *testing.T) {
	tests := []struct {
		name    string
		files   []string
		want    string
		wantErr error
	}{
		{name: "empty storage", wantErr: ErrNoDumpFoundInStorage},
		{
			name:    "only an unfinished dump",
			files:   []string{"100/toc.dat"},
			wantErr: ErrNoDumpFoundInStorage,
		},
		{
			name: "skips the newer unfinished dump",
			files: []string{
				path.Join("100", cmdInternals.MetadataJsonFileName),
				path.Join("200", cmdInternals.MetadataJsonFileName),
				"300/toc.dat",
			},
			want: "200",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := inmemory.New("")
			for _, f := range tt.files {
				require.NoError(t, st.PutObject(ctx, f, strings.NewReader("{}")))
			}
			got, err := LatestDumpId(ctx, st)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
