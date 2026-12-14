// Copyright 2023 Greenmask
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

package cmd_runner

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunWithEnv(t *testing.T) {
	if os.Getenv("GREENMASK_CMD_RUNNER_HELPER") == "1" {
		fmt.Println("PGPASSWORD=" + os.Getenv("PGPASSWORD"))
		os.Exit(0)
	}
	t.Setenv("PGPASSWORD", "inherited")
	var buf bytes.Buffer
	logger := zerolog.New(&buf)

	err := RunWithEnv(context.Background(), &logger, os.Args[0],
		[]string{"GREENMASK_CMD_RUNNER_HELPER=1", "PGPASSWORD=s3cret"}, "-test.run=^TestRunWithEnv$")

	require.NoError(t, err)
	assert.Contains(t, buf.String(), `"Stdout":"PGPASSWORD=s3cret"`)
}
