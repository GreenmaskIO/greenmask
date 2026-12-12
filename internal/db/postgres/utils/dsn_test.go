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

package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRedactConnStringInArgs(t *testing.T) {
	tests := []struct {
		name   string
		dbName string
		want   string
	}{
		{"URI", "postgresql://alice:s3cret@db:5432/shop", "***"},
		{"short URI scheme", "postgres://alice:s3cret@db/shop", "***"},
		{"keyword/value", `host=db password=s3\ cret dbname=shop`, "***"},
		{"plain database name", "shop", "shop"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"--format", "d", "--dbname", tt.dbName, "--host", "db"}

			redacted := RedactConnStringInArgs(args)

			assert.Equal(t, []string{"--format", "d", "--dbname", tt.want, "--host", "db"}, redacted)
			assert.Equal(t, tt.dbName, args[3], "the arguments passed to the command must not change")
		})
	}
}

func TestMovePasswordToEnv(t *testing.T) {
	tests := []struct {
		name     string
		dbName   string
		want     string
		password string
	}{
		{"URI", "postgresql://alice:s3cret@db:5432/shop", "postgresql://alice@db:5432/shop", "s3cret"},
		{"URI with encoded password", "postgres://alice:s3%40cret%20pw@db/shop?sslmode=disable",
			"postgres://alice@db/shop?sslmode=disable", "s3@cret pw"},
		{"URI password parameter", "postgresql://alice@db/shop?sslmode=disable&password=s3cret&connect_timeout=5",
			"postgresql://alice@db/shop?sslmode=disable&connect_timeout=5", "s3cret"},
		{"URI parameter overrides user info", "postgresql://alice:old@db/shop?password=new",
			"postgresql://alice@db/shop", "new"},
		{"keyword/value", "host=db password=s3cret dbname=shop", "host=db dbname=shop", "s3cret"},
		{"quoted keyword/value", `host=db password = 's3 \'cret' dbname=shop`, "host=db dbname=shop", "s3 'cret"},
		{"escaped space", `host=db password=s3\ cret dbname=shop`, "host=db dbname=shop", "s3 cret"},
		{"last password wins", "password=old host=db password=new", "host=db", "new"},
		{"URI without password", "postgresql://alice@db/shop", "postgresql://alice@db/shop", ""},
		{"keyword/value without password", "host=db dbname=shop", "host=db dbname=shop", ""},
		{"unterminated quote", "host=db password='s3cret", "host=db password='s3cret", ""},
		{"empty password", "host=db password=", "host=db password=", ""},
		{"plain database name", "shop", "shop", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"--format", "d", "--dbname", tt.dbName, "--host", "db"}

			res, env := MovePasswordToEnv(args)

			assert.Equal(t, []string{"--format", "d", "--dbname", tt.want, "--host", "db"}, res)
			if tt.password == "" {
				assert.Nil(t, env)
			} else {
				assert.Equal(t, []string{"PGPASSWORD=" + tt.password}, env)
			}
			assert.Equal(t, tt.dbName, args[3], "the original arguments must not change")
		})
	}
}
