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

package restorers

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/greenmaskio/storages"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rs/zerolog/log"

	"github.com/greenmaskio/greenmask/internal/db/postgres/pgcopy"
	"github.com/greenmaskio/greenmask/internal/db/postgres/pgrestore"
	"github.com/greenmaskio/greenmask/internal/db/postgres/toc"
	"github.com/greenmaskio/greenmask/internal/db/postgres/utils"
	"github.com/greenmaskio/greenmask/internal/domains"
	"github.com/greenmaskio/greenmask/internal/utils/reader"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
)

type TableRestorerInsertFormat struct {
	*restoreBase
	Table            *toolkit.Table
	query            string
	globalExclusions *domains.GlobalDataRestorationErrorExclusions
	tableExclusion   *domains.TablesDataRestorationErrorExclusions
	updateConstraint *domains.TablesDataRestorationConflictDoUpdateConstraint
}

func NewTableRestorerInsertFormat(
	entry *toc.Entry, t *toolkit.Table, st storages.Storager, opt *pgrestore.DataSectionSettings,
	exclusions *domains.DataRestorationErrorExclusions, updateConstraints []*domains.TablesDataRestorationConflictDoUpdateConstraint,
) *TableRestorerInsertFormat {

	var (
		tableExclusion   *domains.TablesDataRestorationErrorExclusions
		globalExclusion  *domains.GlobalDataRestorationErrorExclusions
		updateConstraint *domains.TablesDataRestorationConflictDoUpdateConstraint
	)

	if exclusions != nil {
		globalExclusion = exclusions.Global
		idx := slices.IndexFunc(exclusions.Tables, func(t *domains.TablesDataRestorationErrorExclusions) bool {
			schema := fmt.Sprintf(`"%s"`, t.Schema)
			if len(t.Schema) > 0 && t.Schema[0] != '"' {
				schema = fmt.Sprintf(`"%s"`, t.Schema)
			}
			table := fmt.Sprintf(`"%s"`, t.Name)
			if len(t.Name) > 0 && t.Name[0] != '"' {
				table = fmt.Sprintf(`"%s"`, t.Name)
			}
			return (schema == *entry.Namespace) && table == *entry.Tag
		})
		if idx != -1 {
			tableExclusion = exclusions.Tables[idx]
		}
	}
	if updateConstraints != nil {
		idx := slices.IndexFunc(updateConstraints, func(t *domains.TablesDataRestorationConflictDoUpdateConstraint) bool {
			schema := fmt.Sprintf(`"%s"`, t.Schema)
			if len(t.Schema) > 0 && t.Schema[0] != '"' {
				schema = fmt.Sprintf(`"%s"`, t.Schema)
			}
			table := fmt.Sprintf(`"%s"`, t.Name)
			if len(t.Name) > 0 && t.Name[0] != '"' {
				table = fmt.Sprintf(`"%s"`, t.Name)
			}
			return (schema == *entry.Namespace) && table == *entry.Tag
		})
		if idx != -1 {
			updateConstraint = updateConstraints[idx]
		}
	}

	return &TableRestorerInsertFormat{
		restoreBase:      newRestoreBase(entry, st, opt),
		Table:            t,
		globalExclusions: globalExclusion,
		tableExclusion:   tableExclusion,
		updateConstraint: updateConstraint,
	}
}

func (td *TableRestorerInsertFormat) GetEntry() *toc.Entry {
	return td.entry
}

func (td *TableRestorerInsertFormat) Execute(ctx context.Context, conn utils.PGConnector) error {
	r, err := td.getObject(ctx)
	if err != nil {
		return fmt.Errorf("cannot get storage object: %w", err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			log.Warn().
				Err(err).
				Str("objectName", td.DebugInfo()).
				Msg("cannot close storage object")
		}
	}()

	if err = td.streamInsertData(ctx, conn.GetConn(), r); err != nil {
		if td.opt.ExitOnError {
			return fmt.Errorf("error streaming pgcopy data: %w", err)
		}
		return &IgnoredError{Err: fmt.Errorf("error streaming pgcopy data: %w", err)}
	}
	return nil
}

func (td *TableRestorerInsertFormat) streamInsertData(ctx context.Context, conn *pgx.Conn, r io.Reader) error {
	// Streaming pgcopy data from table dump
	buf := bufio.NewReader(r)

	row := pgcopy.NewRow(pgcopy.UseDynamicSize)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// TODO: This might require some optimization because too many allocations
		line, err := reader.ReadLine(buf, nil)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("error readimg from table dump: %w", err)
		}
		if isTerminationSeq(line) {
			break
		}
		if err = row.Decode(line); err != nil {
			return fmt.Errorf("error decoding line: %w", err)
		}

		if err = td.insertData(ctx, conn, row); err != nil {
			if !td.isErrorAllowed(err) {
				return fmt.Errorf("error inserting data: %w", err)
			} else {
				log.Debug().Err(err).Msgf("skipping error because in insert_error_exclusions: error inserting data: %s", td.DebugInfo())
			}
		}

	}
	return nil
}

func (td *TableRestorerInsertFormat) generateInsertStmt(onConflictDoNothing bool, onConflictDoUpdate bool) string {
	var placeholders []string
	var columnNames []string
	columns := getRealColumns(td.Table.Columns)
	for i := 0; i < len(columns); i++ {
		column := fmt.Sprintf(`"%s"`, columns[i].Name)
		columnNames = append(columnNames, column)
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
	}
	var onConflict string
	if onConflictDoNothing {
		onConflict = " ON CONFLICT DO NOTHING"
	} else if onConflictDoUpdate {
		if td.updateConstraint != nil {
			var assignments []string
			for i := 0; i < len(columns); i++ {
				column := fmt.Sprintf(`"%s" = excluded."%s"`, columns[i].Name, columns[i].Name)
				assignments = append(assignments, column)
			}
			onConflict = fmt.Sprintf(
				" ON CONFLICT ON CONSTRAINT %s DO UPDATE SET %s",
				td.updateConstraint.Constraint,
				strings.Join(assignments, ", "))

			log.Debug().Msgf("    %s", onConflict)

			// onConflict = ""
		}
	}

	overridingSystemValue := ""
	if td.opt.OverridingSystemValue {
		overridingSystemValue = "OVERRIDING SYSTEM VALUE "
	}

	tableName := *td.entry.Tag
	tableSchema := *td.entry.Namespace

	if td.Table.RootPtOid != 0 {
		tableName = td.Table.RootPtName
		tableSchema = td.Table.RootPtSchema
	}

	res := fmt.Sprintf(
		`INSERT INTO %s.%s (%s) %sVALUES(%s)%s`,
		tableSchema,
		tableName,
		strings.Join(columnNames, ", "),
		overridingSystemValue,
		strings.Join(placeholders, ", "),
		onConflict,
	)
	return res
}

func (td *TableRestorerInsertFormat) insertData(
	ctx context.Context, conn *pgx.Conn, row *pgcopy.Row,
) error {
	if td.query == "" {
		td.query = td.generateInsertStmt(td.opt.OnConflictDoNothing, td.opt.OnConflictDoUpdate)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("cannot start transaction (restoring %s): %w", td.DebugInfo(), err)
	}

	if err := td.setupTx(ctx, tx); err != nil {
		rollbackTransaction(ctx, tx, td.entry)
		return fmt.Errorf("cannot setup transaction: %w", err)
	}

	// TODO: The implementation based on Exec is not efficient for bulk inserts.
	// 	 Consider rewrite to string literal that contains generated statement instead of using prepared statement
	//	 in driver
	_, err = tx.Exec(ctx, td.query, getAllArguments(row)...)
	if err != nil {
		rollbackTransaction(ctx, tx, td.entry)
		return err
	}

	if err := td.resetTx(ctx, tx); err != nil {
		rollbackTransaction(ctx, tx, td.entry)
		return fmt.Errorf("cannot reset transaction: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("cannot commit transaction (restoring %s): %w", td.DebugInfo(), err)
	}
	return nil
}

func (td *TableRestorerInsertFormat) isErrorAllowed(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}

	if td.tableExclusion != nil {
		if slices.Contains(td.tableExclusion.ErrorCodes, pgErr.Code) {
			return true
		}
		if slices.Contains(td.tableExclusion.Constraints, pgErr.ConstraintName) {
			return true
		}

	} else if td.globalExclusions != nil {
		if slices.Contains(td.globalExclusions.ErrorCodes, pgErr.Code) {
			return true
		}
		if slices.Contains(td.globalExclusions.Constraints, pgErr.ConstraintName) {
			return true
		}
	}
	return false
}

func getAllArguments(row *pgcopy.Row) []any {
	var res []any
	for i := 0; i < row.Length(); i++ {
		var attrValue any
		data, err := row.GetColumn(i)
		if err != nil {
			panic(fmt.Errorf("error getting column %d: %w", i, err))
		}

		if data.IsNull {
			attrValue = nil
		} else {
			attrValue = string(data.Data)
		}
		res = append(res, attrValue)
	}
	return res
}

func isTerminationSeq(data []byte) bool {
	if data[0] == '\\' && data[1] == '.' {
		return true
	}
	return false
}

// GetRealColumns - returns only real columns (not generated)
func getRealColumns(columns []*toolkit.Column) []*toolkit.Column {
	res := make([]*toolkit.Column, 0, len(columns))
	for _, col := range columns {
		if col.IsGenerated {
			continue
		}
		res = append(res, col)
	}
	return res
}

func getUniqueConstraint(constraints []toolkit.Constraint, columns []*toolkit.Column) []string {
	log.Debug().Msgf("Looking for unique constraints: %d constraints total", len(constraints))
	for _, c := range constraints {
		log.Debug().Msgf("    This constraint is a %s", c.Type())
		if c.Type() == toolkit.UniqueConstraintType {
			uniq, ok := c.(*toolkit.Unique)
			if ok {
				colIds := uniq.Columns
				res := make([]string, len(colIds))
				for _, attNum := range uniq.Columns {
					log.Debug().Msgf("        looking for attNum %d", attNum)
					columnIdx := slices.IndexFunc(columns, func(column *toolkit.Column) bool {
						return column.Num == attNum
					})
					if columnIdx == -1 {
						panic("unable to find column by attnum")
					}
					res[columnIdx] = columns[columnIdx].Name
				}
				return res
			} else {
				log.Debug().Msgf("    but could not cast it ?!?")
			}
		}
	}
	return nil
}
