package cmd

import (
	"testing"

	"github.com/greenmaskio/greenmask/internal/db/postgres/entries"
	"github.com/greenmaskio/greenmask/internal/db/postgres/toc"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDump_MergeTocEntries(t *testing.T) {
	// helper to build minimal TOC entries
	e := func(id int32, section int32) *toc.Entry {
		return &toc.Entry{
			DumpId:  id,
			Section: section,
		}
	}

	dumpIds := func(entries []*toc.Entry) []int32 {
		out := make([]int32, 0, len(entries))
		for _, e := range entries {
			out = append(out, e.DumpId)
		}
		return out
	}

	t.Run("no data entries returns schema as-is", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(1, toc.SectionPreData),
			e(2, toc.SectionPreData),
			e(3, toc.SectionPostData),
		}

		res, err := d.MergeTocEntries(schema, nil)
		require.NoError(t, err)
		assert.Equal(t, dumpIds(schema), dumpIds(res))
	})

	t.Run("all sections exist predata data postdata", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(1, toc.SectionPreData),
			e(2, toc.SectionPreData),
			e(3, toc.SectionPostData),
			e(4, toc.SectionPostData),
		}

		data := []*toc.Entry{
			e(10, toc.SectionData),
			e(11, toc.SectionData),
		}

		res, err := d.MergeTocEntries(schema, data)
		require.NoError(t, err)

		assert.Equal(
			t,
			[]int32{1, 2, 10, 11, 3, 4},
			dumpIds(res),
		)
	})

	t.Run("no postdata section", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(1, toc.SectionPreData),
			e(2, toc.SectionPreData),
			e(3, toc.SectionPreData),
		}

		data := []*toc.Entry{
			e(10, toc.SectionData),
		}

		res, err := d.MergeTocEntries(schema, data)
		require.NoError(t, err)

		// PreData -> Data, no duplication
		assert.Equal(
			t,
			[]int32{1, 2, 3, 10},
			dumpIds(res),
		)
	})

	t.Run("no predata section", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(3, toc.SectionPostData),
			e(4, toc.SectionPostData),
		}

		data := []*toc.Entry{
			e(10, toc.SectionData),
		}

		res, err := d.MergeTocEntries(schema, data)
		require.NoError(t, err)

		// Data -> PostData
		assert.Equal(
			t,
			[]int32{10, 3, 4},
			dumpIds(res),
		)
	})

	t.Run("schema without sections only data returned", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(1, toc.SectionNone),
			e(2, toc.SectionNone),
		}

		data := []*toc.Entry{
			e(10, toc.SectionData),
		}

		res, err := d.MergeTocEntries(schema, data)
		require.NoError(t, err)

		assert.Equal(
			t,
			[]int32{10},
			dumpIds(res),
		)
	})

	t.Run("regression no duplicated schema entries", func(t *testing.T) {
		d := &Dump{}

		schema := []*toc.Entry{
			e(1, toc.SectionPreData),
			e(2, toc.SectionPreData),
		}

		data := []*toc.Entry{
			e(10, toc.SectionData),
		}

		res, err := d.MergeTocEntries(schema, data)
		require.NoError(t, err)

		ids := dumpIds(res)

		assert.Equal(t, []int32{1, 2, 10}, ids)
		assert.Len(t, ids, 3)
	})
}

func TestBuildDumpDependencies_partitionedTable(t *testing.T) {
	// guests <- sales (partitioned: sales_2023, sales_2024) <- refunds. refunds comes before the partitions in the
	// table order, as it does when the partitions are attached after refunds is created.
	const guests, sales, sales2023, sales2024, refunds toolkit.Oid = 1, 2, 3, 4, 5
	table := func(oid toolkit.Oid, relKind rune, dumpId int32) *entries.Table {
		return &entries.Table{Table: &toolkit.Table{Oid: oid}, RelKind: relKind, DumpId: dumpId}
	}
	tables := []*entries.Table{
		table(guests, 'r', 10), table(sales, 'p', 11), table(sales2023, 'r', 12),
		table(sales2024, 'r', 13), table(refunds, 'r', 14),
	}
	schema := toolkit.DatabaseSchema{
		{Oid: guests, Kind: "r"},
		{Oid: sales, Kind: "p", Children: []toolkit.Oid{sales2023, sales2024}},
		{Oid: sales2023, Kind: "r", Parent: sales},
		{Oid: sales2024, Kind: "r", Parent: sales},
		{Oid: refunds, Kind: "r"},
	}
	sortedOids := []toolkit.Oid{guests, sales, refunds, sales2023, sales2024}
	graph := map[toolkit.Oid][]toolkit.Oid{
		guests:    {},
		sales:     {guests},
		sales2023: {guests},
		sales2024: {guests},
		refunds:   {sales},
	}

	deps, order := buildDumpDependencies(sortedOids, graph, tables, schema)

	// refunds waits for the partitions, which have data entries, not for the partitioned table, which has none
	assert.Equal(t, []int32{12, 13}, deps[14])
	assert.Equal(t, []int32{10}, deps[12])
	// the partitions take the place of the partitioned table, before refunds, and appear once
	assert.Equal(t, []int32{10, 12, 13, 11, 14}, order)
}
