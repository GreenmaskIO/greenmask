package subset

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/greenmaskio/greenmask/internal/db/postgres/entries"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
)

func TestCteQuery_generateQuery_excludesGeneratedColumns(t *testing.T) {
	// A self-referencing table (tasks.parent_id -> tasks.id) with a generated column.
	// The restore omits generated columns from its COPY column list, so the dump must too.
	table := &entries.Table{
		Table: &toolkit.Table{
			Oid:        1,
			Schema:     "public",
			Name:       "tasks",
			PrimaryKey: []string{"id"},
			Columns: []*toolkit.Column{
				{Name: "id"},
				{Name: "parent_id"},
				{Name: "status", IsGenerated: true},
			},
		},
	}
	link := &TableLink{idx: 1, table: table}
	c := &Component{
		cycles:        [][]*Edge{{{id: 1, idx: 1, isNullable: true, from: link, to: link}}},
		groupedCycles: map[string][]int{"1": {0}},
	}
	q := newCteQuery(c)
	q.addItem("public__tasks__ids", `SELECT "public"."tasks"."id" FROM "public"."tasks"`)

	require.Equal(
		t,
		`WITH RECURSIVE  public__tasks__ids AS (SELECT "public"."tasks"."id" FROM "public"."tasks") `+
			`SELECT "public"."tasks"."id", "public"."tasks"."parent_id" FROM "public"."tasks" `+
			`WHERE ("public"."tasks"."id") IN (SELECT "public__tasks__ids"."id" FROM "public__tasks__ids")`,
		q.generateQuery(table),
	)
}
