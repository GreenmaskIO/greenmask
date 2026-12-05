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
	"errors"
	"net/url"
	"slices"
	"strings"
)

// IsConnString reports whether a --dbname value is a connection string rather than a plain
// database name. libpq treats it as one when it starts with postgresql:// or postgres://, or
// contains =.
func IsConnString(dbName string) bool {
	return isURI(dbName) || strings.Contains(dbName, "=")
}

func isURI(dbName string) bool {
	return strings.HasPrefix(dbName, "postgresql://") || strings.HasPrefix(dbName, "postgres://")
}

// MovePasswordToEnv returns a copy of pg_dump or pg_restore arguments with the password taken
// out of a --dbname connection string, and a PGPASSWORD entry that passes it to the command
// instead, since other users can see command arguments in ps. When there is no password, or
// libpq would reject the connection string, the arguments are kept and env is nil.
func MovePasswordToEnv(args []string) (res []string, env []string) {
	res = slices.Clone(args)
	for i := 0; i < len(res)-1; i++ {
		if res[i] != "--dbname" || !IsConnString(res[i+1]) {
			continue
		}
		var connStr, password string
		var ok bool
		if isURI(res[i+1]) {
			connStr, password, ok = cutURIPassword(res[i+1])
		} else {
			connStr, password, ok = cutKeywordValuePassword(res[i+1])
		}
		if ok {
			res[i+1] = connStr
			env = []string{"PGPASSWORD=" + password}
		}
	}
	return res, env
}

// cutURIPassword returns a postgresql://[user[:password]@][host][/dbname][?param=value&...] URI
// without its password, and the decoded password. Like libpq, it reads the user info up to
// the first @ unless a / comes first, and a password query parameter overrides the one in the
// user info.
func cutURIPassword(uri string) (string, string, bool) {
	start := strings.Index(uri, "://") + len("://")
	scheme, rest := uri[:start], uri[start:]
	var userInfo, password string
	if end := strings.IndexAny(rest, "@/"); end >= 0 && rest[end] == '@' {
		userInfo, rest = rest[:end+1], rest[end+1:]
		if user, encoded, hasPassword := strings.Cut(userInfo[:end], ":"); hasPassword {
			decoded, err := uriDecode(encoded)
			if err != nil {
				return uri, "", false
			}
			// Keep the @, otherwise libpq could read user info from an @ further on.
			userInfo, password = user+"@", decoded
		}
	}

	hostAndDb, query, hasQuery := strings.Cut(rest, "?")
	var params []string
	if hasQuery && query != "" {
		for _, param := range strings.Split(query, "&") {
			keyword, value, ok := strings.Cut(param, "=")
			if !ok || strings.Contains(value, "=") {
				return uri, "", false
			}
			keyword, err := uriDecode(keyword)
			if err != nil {
				return uri, "", false
			}
			if keyword != "password" {
				params = append(params, param)
				continue
			}
			if password, err = uriDecode(value); err != nil || password == "" {
				return uri, "", false
			}
		}
	}
	if password == "" {
		return uri, "", false
	}

	res := scheme + userInfo + hostAndDb
	if len(params) > 0 {
		res += "?" + strings.Join(params, "&")
	}
	return res, password, true
}

// uriDecode decodes %XX sequences. Like libpq, it rejects a broken sequence and %00.
func uriDecode(s string) (string, error) {
	res, err := url.PathUnescape(s)
	if err != nil {
		return "", err
	}
	if strings.ContainsRune(res, 0) {
		return "", errors.New("%00 in a URI value")
	}
	return res, nil
}

// cutKeywordValuePassword returns a keyword=value connection string without its password, and
// the password. It parses the string like libpq: pairs are separated by spaces, spaces around
// = are allowed, a value can be in single quotes, a backslash escapes the next character, and
// the last password wins.
func cutKeywordValuePassword(connStr string) (string, string, bool) {
	var pairs []string
	var password string
	i := 0
	for i < len(connStr) {
		if isSpace(connStr[i]) {
			i++
			continue
		}
		start := i
		for i < len(connStr) && connStr[i] != '=' && !isSpace(connStr[i]) {
			i++
		}
		keyword := connStr[start:i]
		for i < len(connStr) && isSpace(connStr[i]) {
			i++
		}
		if i == len(connStr) || connStr[i] != '=' {
			return connStr, "", false
		}
		i++
		for i < len(connStr) && isSpace(connStr[i]) {
			i++
		}

		var value strings.Builder
		if i < len(connStr) && connStr[i] == '\'' {
			i++
			for {
				if i == len(connStr) {
					return connStr, "", false
				}
				c := connStr[i]
				i++
				if c == '\'' {
					break
				}
				if c == '\\' {
					if i == len(connStr) {
						continue
					}
					c = connStr[i]
					i++
				}
				value.WriteByte(c)
			}
		} else {
			for i < len(connStr) && !isSpace(connStr[i]) {
				c := connStr[i]
				i++
				if c == '\\' {
					if i == len(connStr) {
						break
					}
					c = connStr[i]
					i++
				}
				value.WriteByte(c)
			}
		}

		if keyword != "password" {
			pairs = append(pairs, connStr[start:i])
			continue
		}
		// An empty password also stops libpq from reading PGPASSWORD, so leave it to libpq.
		if value.Len() == 0 {
			return connStr, "", false
		}
		password = value.String()
	}
	if password == "" {
		return connStr, "", false
	}
	return strings.Join(pairs, " "), password, true
}

// isSpace matches C's isspace, which libpq uses to separate keyword/value pairs.
func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

// RedactConnStringInArgs returns a copy of pg_dump or pg_restore arguments with the --dbname
// value replaced by *** when it is a connection string, since it can hold a password. A plain
// database name is kept, and the arguments passed to the command are not changed.
func RedactConnStringInArgs(args []string) []string {
	res := slices.Clone(args)
	for i := 0; i < len(res)-1; i++ {
		if res[i] == "--dbname" && IsConnString(res[i+1]) {
			res[i+1] = "***"
		}
	}
	return res
}
