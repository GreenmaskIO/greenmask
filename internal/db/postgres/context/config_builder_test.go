package context

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/greenmaskio/greenmask/internal/db/postgres/entries"
	"github.com/greenmaskio/greenmask/internal/db/postgres/pgdump"
	"github.com/greenmaskio/greenmask/internal/db/postgres/subset"
	"github.com/greenmaskio/greenmask/internal/db/postgres/transformers"
	"github.com/greenmaskio/greenmask/internal/db/postgres/transformers/utils"
	"github.com/greenmaskio/greenmask/internal/domains"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
)

const (
	testContainerPgVersion   = 17
	testContainerPort        = "5432"
	testContainerDatabase    = "testdb"
	testContainerUser        = "testuser"
	testContainerPassword    = "testpassword"
	testContainerImage       = "postgres:17"
	testContainerExposedPort = "5432/tcp"
)

const (
	configBuilderTestDb = `
------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------

-- tables with end-to-end FK/PK relationships

	-- Step 1: Create TableA with a composite primary key
CREATE TABLE TableA
(
    id1  INT,
    id2  INT,
    data VARCHAR(50),
    PRIMARY KEY (id1, id2)
);

-- Step 2: Create TableB with a composite primary key and a foreign key reference to TableA
CREATE TABLE TableB
(
    id1    INT,
    id2    INT,
    detail VARCHAR(50),
    PRIMARY KEY (id1, id2),
    FOREIGN KEY (id1, id2) REFERENCES TableA (id1, id2) ON DELETE CASCADE
);

-- Step 3: Create TableC with a composite primary key and a foreign key reference to TableB
CREATE TABLE TableC
(
    id1         INT,
    id2         INT,
    description VARCHAR(50),
    PRIMARY KEY (id1, id2),
    FOREIGN KEY (id1, id2) REFERENCES TableB (id1, id2) ON DELETE CASCADE
);

-- Step 4: Insert sample data into TableA
INSERT INTO TableA (id1, id2, data)
VALUES (1, 1, 'Data A1'),
       (2, 1, 'Data A2'),
       (3, 1, 'Data A3');

-- Step 5: Insert sample data into TableB, referencing TableA
INSERT INTO TableB (id1, id2, detail)
VALUES (1, 1, 'Detail B1'),
       (2, 1, 'Detail B2'),
       (3, 1, 'Detail B3');

-- Step 6: Insert sample data into TableC, referencing TableB
INSERT INTO TableC (id1, id2, description)
VALUES (1, 1, 'Description C1'),
       (2, 1, 'Description C2'),
       (3, 1, 'Description C3');


-- Step 1: Create TableD with a serial primary key and a composite foreign key reference to TableC
CREATE TABLE TableD
(
    id           SERIAL PRIMARY KEY, -- Unique identifier for TableD
    id1          INT,
    id2          INT,
    extra_detail VARCHAR(50),
    UNIQUE (id1, id2),               -- Composite unique constraint for id1 and id2
    FOREIGN KEY (id1, id2) REFERENCES TableC (id1, id2) ON DELETE CASCADE
);

-- Step 2: Create TableE with a reference to TableD based on the primary key id
CREATE TABLE TableE
(
    id              SERIAL PRIMARY KEY, -- Unique identifier for TableE
    tabled_id       INT,
    additional_info VARCHAR(50),
    FOREIGN KEY (tabled_id) REFERENCES TableD (id) ON DELETE CASCADE
);

-- Step 3: Insert sample data into TableD referencing TableC
INSERT INTO TableD (id1, id2, extra_detail)
VALUES (1, 1, 'Extra Detail D1'),
       (2, 1, 'Extra Detail D2'),
       (3, 1, 'Extra Detail D3');

-- Step 4: Insert sample data into TableE referencing TableD
-- Use the 'id' from TableD for the 'tabled_id' in TableE
INSERT INTO TableE (tabled_id, additional_info)
VALUES (1, 'Additional Info E1'),
       (2, 'Additional Info E2'),
       (3, 'Additional Info E3');

------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------

CREATE TABLE sales
(
    sale_id   SERIAL         NOT NULL,
    sale_date DATE           NOT NULL,
    amount    NUMERIC(10, 2) NOT NULL
) PARTITION BY RANGE (EXTRACT(YEAR FROM sale_date));

-- Step 2: Create first-level partitions by year
CREATE TABLE sales_2022 PARTITION OF sales
    FOR VALUES FROM (2022) TO (2023)
    PARTITION BY LIST (EXTRACT(MONTH FROM sale_date));

CREATE TABLE sales_2023 PARTITION OF sales
    FOR VALUES FROM (2023) TO (2024)
    PARTITION BY LIST (EXTRACT(MONTH FROM sale_date));

-- Step 3: Create second-level partitions by month for each year, adding PRIMARY KEY on each partition

-- Monthly partitions for 2022
CREATE TABLE sales_2022_jan PARTITION OF sales_2022 FOR VALUES IN (1)
    WITH (fillfactor = 70);
CREATE TABLE sales_2022_feb PARTITION OF sales_2022 FOR VALUES IN (2);
CREATE TABLE sales_2022_mar PARTITION OF sales_2022 FOR VALUES IN (3);
-- Continue adding monthly partitions for 2022...

-- Monthly partitions for 2023
CREATE TABLE sales_2023_jan PARTITION OF sales_2023 FOR VALUES IN (1);
CREATE TABLE sales_2023_feb PARTITION OF sales_2023 FOR VALUES IN (2);
CREATE TABLE sales_2023_mar PARTITION OF sales_2023 FOR VALUES IN (3);
-- Continue adding monthly partitions for 2023...

-- Step 4: Insert sample data
INSERT INTO sales (sale_date, amount)
VALUES ('2022-01-15', 100.00);
INSERT INTO sales (sale_date, amount)
VALUES ('2022-02-20', 150.00);
INSERT INTO sales (sale_date, amount)
VALUES ('2023-03-10', 200.00);

------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE public.users
(
    id              uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    username        character varying                      NOT NULL
);

ALTER TABLE public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);

CREATE TABLE public.posts
(
    id              uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    title           character varying                      NOT NULL,
    user_id         uuid                                   NOT NULL,
    CONSTRAINT posts_user_id_fkey FOREIGN KEY (user_id)
        REFERENCES public.users (id) MATCH SIMPLE
);

ALTER TABLE public.posts
    ADD CONSTRAINT posts_pkey PRIMARY KEY (id);

INSERT INTO public.users (id, username)
VALUES ('4a6ea148-076b-4eb0-985b-390cf49e8338', 'admin');

INSERT INTO public.posts (title, user_id)
VALUES ('Hello World', '4a6ea148-076b-4eb0-985b-390cf49e8338');


INSERT INTO public.users (username)
VALUES ('user');

INSERT INTO public.posts (title, user_id)
VALUES ('Hello World', (SELECT id FROM users WHERE username = 'user'));

CREATE TABLE public.customers
(
    code text PRIMARY KEY
);

CREATE TABLE public.orders
(
    order_id      int4 PRIMARY KEY,
    customer_code text REFERENCES public.customers (code)
);

INSERT INTO public.customers (code)
VALUES ('ACC-98765-4321');

INSERT INTO public.orders (order_id, customer_code)
VALUES (1, 'ACC-98765-4321');

-- tables created before the table they reference or the partitioned table they belong to

CREATE TABLE public.addresses
(
    id        int4 PRIMARY KEY,
    person_id int4,
    active    bool
);

CREATE TABLE public.persons
(
    id int4 PRIMARY KEY
);

ALTER TABLE public.addresses
    ADD FOREIGN KEY (person_id) REFERENCES public.persons (id);

CREATE TABLE public.visits_2023
(
    visited_at date NOT NULL,
    active     bool
);

CREATE TABLE public.visits
(
    visited_at date NOT NULL,
    active     bool
) PARTITION BY RANGE (visited_at);

ALTER TABLE public.visits
    ATTACH PARTITION public.visits_2023 FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');

-- a partition that gets transformers both from a referenced table and from its partitioned table

CREATE TABLE public.guests
(
    id int4 PRIMARY KEY
);

CREATE TABLE public.stays
(
    guest_id  int4 NOT NULL REFERENCES public.guests (id),
    stayed_at date NOT NULL,
    active    bool
) PARTITION BY RANGE (stayed_at);

CREATE TABLE public.stays_2023 PARTITION OF public.stays FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
`
)

func Test_isTransformerAllowedToApplyForReferences(t *testing.T) {
	r := utils.DefaultTransformerRegistry

	t.Run("RandomInt and hash engine", func(t *testing.T) {
		cfg := &domains.TransformerConfig{
			Name:               transformers.RandomIntTransformerName,
			ApplyForReferences: true,
			Params: toolkit.StaticParameters{
				"column": toolkit.ParamsValue("id"),
				"engine": toolkit.ParamsValue("hash"),
			},
		}
		ok, w := isTransformerAllowedToApplyForReferences(cfg, r)
		require.Empty(t, w)
		require.True(t, ok)
	})

	t.Run("RandomInt and without hash engine", func(t *testing.T) {
		cfg := &domains.TransformerConfig{
			Name:               transformers.RandomIntTransformerName,
			ApplyForReferences: true,
			Params: toolkit.StaticParameters{
				"column": toolkit.ParamsValue("id"),
				"engine": toolkit.ParamsValue("random"),
			},
		}
		ok, w := isTransformerAllowedToApplyForReferences(cfg, r)
		require.NotEmpty(t, w)
		require.False(t, ok)
	})

	t.Run("deterministic transformers without engine parameter", func(t *testing.T) {
		for _, name := range []string{
			transformers.ReplaceTransformerName, transformers.RegexpReplaceTransformerName,
		} {
			cfg := &domains.TransformerConfig{
				Name:               name,
				ApplyForReferences: true,
				Params: toolkit.StaticParameters{
					"column": toolkit.ParamsValue("id"),
				},
			}
			ok, w := isTransformerAllowedToApplyForReferences(cfg, r)
			require.Empty(t, w, name)
			require.True(t, ok, name)
		}
	})

	t.Run("Template", func(t *testing.T) {
		cfg := &domains.TransformerConfig{
			Name:               transformers.TemplateTransformerName,
			ApplyForReferences: true,
			Params: toolkit.StaticParameters{
				"column": toolkit.ParamsValue("id"),
			},
		}
		ok, w := isTransformerAllowedToApplyForReferences(cfg, r)
		require.NotEmpty(t, w)
		require.False(t, ok)
	})

	t.Run("Unknown name", func(t *testing.T) {
		cfg := &domains.TransformerConfig{
			Name:               "unknown",
			ApplyForReferences: true,
			Params: toolkit.StaticParameters{
				"column": toolkit.ParamsValue("id"),
			},
		}
		ok, w := isTransformerAllowedToApplyForReferences(cfg, r)
		require.NotEmpty(t, w)
		require.False(t, ok)
	})
}

func Test_runPostgresContainer(t *testing.T) {
	ctx := context.Background()
	// Start the PostgreSQL container
	connStr, cleanup, err := runPostgresContainer(ctx)
	require.NoError(t, err)
	defer cleanup() // Ensure the container is terminated after the test

	con, err := pgx.Connect(ctx, connStr)
	require.NoError(t, err)
	defer con.Close(ctx) // nolint: errcheck
	tx, err := con.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx) // nolint: errcheck
}

func Test_validateAndBuildEntriesConfig(t *testing.T) {
	ctx := context.Background()
	// Start the PostgreSQL container
	connStr, cleanup, err := runPostgresContainer(ctx)
	require.NoError(t, err)
	defer cleanup() // Ensure the container is terminated after the test

	con, err := pgx.Connect(ctx, connStr)
	require.NoError(t, err)
	defer con.Close(ctx) // nolint: errcheck
	require.NoError(t, initTables(ctx, con, configBuilderTestDb))

	tx, err := con.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx) // nolint: errcheck

	pgVer := testContainerPgVersion * 10000 // 170000
	opt := &pgdump.Options{}
	typeMap := tx.Conn().TypeMap()
	types, err := buildTypeMap(ctx, tx, typeMap)
	require.NoError(t, err)
	t.Run("Apply for one transformer", func(t *testing.T) {

		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "tablea",
					Transformers: []*domains.TransformerConfig{
						{
							Name: transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id1"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
						{
							Name: transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id2"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"tablea": 2,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForReferences is true", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "tablea",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id1"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id2"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"tablea": 2,
			"tableb": 2,
			"tablec": 2,
			"tabled": 2,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForReferences is true and ref transformer created manually", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "tablea",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id1"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id2"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
				{
					Schema: "public",
					Name:   "tablec",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id1"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id2"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"tablea": 2,
			"tableb": 2,
			"tablec": 2,
			"tabled": 2,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForReferences is true and ref transformer in the middle created manually", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		newTransformers := func() []*domains.TransformerConfig {
			var res []*domains.TransformerConfig
			for _, column := range []string{"id1", "id2"} {
				res = append(res, &domains.TransformerConfig{
					ApplyForReferences: true,
					Name:               transformers.RandomIntTransformerName,
					Params: toolkit.StaticParameters{
						"column": toolkit.ParamsValue(column),
						"engine": toolkit.ParamsValue("hash"),
					},
				})
			}
			return res
		}
		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{Schema: "public", Name: "tablea", Transformers: newTransformers()},
				{Schema: "public", Name: "tableb", Transformers: newTransformers()},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		// Each column is transformed once: tableb takes over the chain from tablea.
		expectedTablesWithTransformer := map[string]int{
			"tablea": 2,
			"tableb": 2,
			"tablec": 2,
			"tabled": 2,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForInherited", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema:            "public",
					Name:              "sales",
					ApplyForInherited: true,
					Transformers: []*domains.TransformerConfig{
						{
							Name: transformers.RandomDateTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("sale_date"),
								"engine": toolkit.ParamsValue("random"),
								"min":    toolkit.ParamsValue("2000-01-01"),
								"max":    toolkit.ParamsValue("2005-01-01"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"sales_2022_jan": 1,
			"sales_2022_feb": 1,
			"sales_2022_mar": 1,
			"sales_2023_jan": 1,
			"sales_2023_feb": 1,
			"sales_2023_mar": 1,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForInherited with manually defined on part", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema:            "public",
					Name:              "sales",
					ApplyForInherited: true,
					Transformers: []*domains.TransformerConfig{
						{
							Name: transformers.RandomDateTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("sale_date"),
								"engine": toolkit.ParamsValue("random"),
								"min":    toolkit.ParamsValue("2000-01-01"),
								"max":    toolkit.ParamsValue("2005-01-01"),
							},
						},
					},
				},
				{
					Schema: "public",
					Name:   "sales_2022_feb",
					Transformers: []*domains.TransformerConfig{
						{
							Name: transformers.RandomDateTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("sale_date"),
								"engine": toolkit.ParamsValue("random"),
								"min":    toolkit.ParamsValue("2001-01-01"),
								"max":    toolkit.ParamsValue("2005-01-01"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"sales_2022_jan": 1,
			"sales_2022_feb": 2,
			"sales_2022_mar": 1,
			"sales_2023_jan": 1,
			"sales_2023_feb": 1,
			"sales_2023_mar": 1,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForReferences is true and only one col in PK", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "tablea",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id1"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
						{
							ApplyForReferences: false,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id2"),
								"engine": toolkit.ParamsValue("random"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		expectedTablesWithTransformer := map[string]int{
			"tablea": 2,
			"tableb": 1,
			"tablec": 1,
			"tabled": 1,
		}

		for _, table := range tables {
			if _, ok := expectedTablesWithTransformer[table.Name]; ok {
				assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
			} else {
				assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
			}
		}
	})

	t.Run("ApplyForReferences for transformers without engine parameter", func(t *testing.T) {
		tests := []struct {
			name   string
			params toolkit.StaticParameters
		}{
			{
				name: transformers.HashTransformerName,
				params: toolkit.StaticParameters{
					"column": toolkit.ParamsValue("code"),
					"salt":   toolkit.ParamsValue("0123456789abcdef0123456789abcdef"),
				},
			},
			{
				name: transformers.ReplaceTransformerName,
				params: toolkit.StaticParameters{
					"column": toolkit.ParamsValue("code"),
					"value":  toolkit.ParamsValue("REDACTED"),
				},
			},
			{
				name: transformers.RegexpReplaceTransformerName,
				params: toolkit.StaticParameters{
					"column":  toolkit.ParamsValue("code"),
					"regexp":  toolkit.ParamsValue("^ACC-"),
					"replace": toolkit.ParamsValue("CUS-"),
				},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
				require.NoError(t, err)
				graph, err := subset.NewGraph(ctx, tx, tables, nil)
				require.NoError(t, err)

				cfg := &domains.Dump{
					Transformation: []*domains.Table{
						{
							Schema: "public",
							Name:   "customers",
							Transformers: []*domains.TransformerConfig{
								{
									ApplyForReferences: true,
									Name:               tt.name,
									Params:             tt.params,
								},
							},
						},
					},
				}
				vw, err := validateAndBuildEntriesConfig(
					ctx, tx, tables, typeMap, cfg,
					utils.DefaultTransformerRegistry, pgVer, types, graph,
				)
				require.NoError(t, err)
				require.False(t, vw.IsFatal())

				expectedTablesWithTransformer := map[string]int{
					"customers": 1,
					"orders":    1,
				}
				for _, table := range tables {
					if _, ok := expectedTablesWithTransformer[table.Name]; ok {
						assert.Equalf(t, expectedTablesWithTransformer[table.Name], len(table.TransformersContext), "Table %s", table.Name)
					} else {
						assert.Empty(t, table.TransformersContext, "Table %s", table.Name)
					}
				}
			})
		}
	})

	t.Run("Own table settings are kept when a table also inherits transformers", func(t *testing.T) {
		tests := []struct {
			name            string
			table           string
			inheritedColumn string
			parent          *domains.Table
		}{
			{
				name:            "ApplyForReferences",
				table:           "addresses",
				inheritedColumn: "person_id",
				parent: &domains.Table{
					Schema: "public",
					Name:   "persons",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomIntTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
			{
				name:            "ApplyForInherited",
				table:           "visits_2023",
				inheritedColumn: "visited_at",
				parent: &domains.Table{
					Schema:            "public",
					Name:              "visits",
					ApplyForInherited: true,
					Transformers: []*domains.TransformerConfig{
						{
							Name: transformers.RandomDateTransformerName,
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("visited_at"),
								"min":    toolkit.ParamsValue("2023-01-01"),
								"max":    toolkit.ParamsValue("2023-12-31"),
							},
						},
					},
				},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
				require.NoError(t, err)
				graph, err := subset.NewGraph(ctx, tx, tables, nil)
				require.NoError(t, err)

				own := &domains.Table{
					Schema:      "public",
					Name:        tt.table,
					SubsetConds: []string{"active"},
					Query:       "SELECT * FROM public." + tt.table + " WHERE active",
					When:        "record.active == true",
					Transformers: []*domains.TransformerConfig{
						{
							Name:   transformers.RandomBoolTransformerName,
							Params: toolkit.StaticParameters{"column": toolkit.ParamsValue("active")},
						},
					},
				}
				cfg := &domains.Dump{Transformation: []*domains.Table{own, tt.parent}}
				vw, err := validateAndBuildEntriesConfig(
					ctx, tx, tables, typeMap, cfg,
					utils.DefaultTransformerRegistry, pgVer, types, graph,
				)
				require.NoError(t, err)
				require.False(t, vw.IsFatal())

				idx := slices.IndexFunc(tables, func(table *entries.Table) bool {
					return table.Name == tt.table
				})
				require.NotEqual(t, -1, idx)
				table := tables[idx]
				// The table's own transformers run after the inherited ones.
				assert.Equal(t, []string{tt.inheritedColumn, "active"}, transformerColumns(t, table))
				assert.Equal(t, []string{"( active )"}, table.SubsetConds)
				assert.Equal(t, own.Query, table.Query)
				assert.Equal(t, own.When, table.When.Condition())
			})
		}
	})

	t.Run("A partition without own config keeps the parent's settings when it also gets a reference", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		guests := &domains.Table{
			Schema: "public",
			Name:   "guests",
			Transformers: []*domains.TransformerConfig{
				{
					ApplyForReferences: true,
					Name:               transformers.RandomIntTransformerName,
					Params: toolkit.StaticParameters{
						"column": toolkit.ParamsValue("id"),
						"engine": toolkit.ParamsValue("hash"),
					},
				},
			},
		}
		stays := &domains.Table{
			Schema:            "public",
			Name:              "stays",
			ApplyForInherited: true,
			SubsetConds:       []string{"active"},
			Query:             "SELECT * FROM public.stays_2023 WHERE active",
			When:              "record.active == true",
			Transformers: []*domains.TransformerConfig{
				{
					Name:   transformers.RandomBoolTransformerName,
					Params: toolkit.StaticParameters{"column": toolkit.ParamsValue("active")},
				},
			},
		}
		cfg := &domains.Dump{Transformation: []*domains.Table{stays, guests}}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		idx := slices.IndexFunc(tables, func(table *entries.Table) bool {
			return table.Name == "stays_2023"
		})
		require.NotEqual(t, -1, idx)
		table := tables[idx]
		assert.Equal(t, []string{"guest_id", "active"}, transformerColumns(t, table))
		assert.Equal(t, []string{"( active )"}, table.SubsetConds)
		assert.Equal(t, stays.Query, table.Query)
		assert.Equal(t, stays.When, table.When.Condition())
	})

	t.Run("ApplyForReferences with when condition inheritance", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "users",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomUuidTransformerName,
							When:               "record.username == 'admin'",
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.True(t, vw.IsFatal())
	})

	t.Run("ApplyForReferences with when condition and FK column reference", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "users",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomUuidTransformerName,
							When:               "record.id == '4a6ea148-076b-4eb0-985b-390cf49e8338'",
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.False(t, vw.IsFatal())

		// Find the posts table and verify its transformer configuration
		var postsTable *entries.Table
		for _, table := range tables {
			if table.Name == "posts" {
				postsTable = table
				break
			}
		}
		require.NotNil(t, postsTable, "posts table not found")
		require.Len(t, postsTable.TransformersContext, 1, "posts table should have one transformer")

		// Verify the inherited when condition with FK column reference
		transformer := postsTable.TransformersContext[0]
		require.NotNil(t, transformer.When)
		expectedCondition := "record.user_id == '4a6ea148-076b-4eb0-985b-390cf49e8338'"
		require.Equal(t, expectedCondition, transformer.When.Condition(), "when condition should be inherited and FK column reference should be replaced")
	})

	t.Run("ApplyForReferences with when condition referencing non-existent column", func(t *testing.T) {
		tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
		require.NoError(t, err)
		graph, err := subset.NewGraph(ctx, tx, tables, nil)
		require.NoError(t, err)

		cfg := &domains.Dump{
			Transformation: []*domains.Table{
				{
					Schema: "public",
					Name:   "users",
					Transformers: []*domains.TransformerConfig{
						{
							ApplyForReferences: true,
							Name:               transformers.RandomUuidTransformerName,
							When:               "record.non_existent_column == 'value'",
							Params: toolkit.StaticParameters{
								"column": toolkit.ParamsValue("id"),
								"engine": toolkit.ParamsValue("hash"),
							},
						},
					},
				},
			},
		}
		vw, err := validateAndBuildEntriesConfig(
			ctx, tx, tables, typeMap, cfg,
			utils.DefaultTransformerRegistry, pgVer, types, graph,
		)
		require.NoError(t, err)
		require.True(t, vw.IsFatal(), "should have fatal validation warnings")

		// Verify the validation warning
		require.True(t, slices.ContainsFunc(vw, func(w *toolkit.ValidationWarning) bool {
			return w.Msg == "cannot inherit condition: column non_existent_column not found in table public.posts"
		}))
	})

	t.Run("ApplyForReferences on a partition", func(t *testing.T) {
		const msg = "apply_for_references is not supported on a partition: set it on the partitioned table with apply_for_inherited"
		for _, tt := range []struct {
			name      string
			inherited bool
			partition bool
		}{
			{name: "sales_2022_jan", partition: true},
			{name: "sales_2022", inherited: true, partition: true},
			{name: "sales", inherited: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				tables, _, _, err := getDumpObjects(ctx, pgVer, tx, opt)
				require.NoError(t, err)
				graph, err := subset.NewGraph(ctx, tx, tables, nil)
				require.NoError(t, err)

				cfg := &domains.Dump{
					Transformation: []*domains.Table{
						{
							Schema:            "public",
							Name:              tt.name,
							ApplyForInherited: tt.inherited,
							Transformers: []*domains.TransformerConfig{
								{
									ApplyForReferences: true,
									Name:               transformers.RandomIntTransformerName,
									Params: toolkit.StaticParameters{
										"column": toolkit.ParamsValue("sale_id"),
										"engine": toolkit.ParamsValue("hash"),
									},
								},
							},
						},
					},
				}
				vw, err := validateAndBuildEntriesConfig(
					ctx, tx, tables, typeMap, cfg,
					utils.DefaultTransformerRegistry, pgVer, types, graph,
				)
				require.NoError(t, err)
				require.Equal(t, tt.partition, vw.IsFatal())
				require.Equal(t, tt.partition, slices.ContainsFunc(vw, func(w *toolkit.ValidationWarning) bool {
					return w.Msg == msg
				}))
			})
		}
	})
}

func Test_validateDoesInheritedConditionHaveAllColumns(t *testing.T) {
	tests := []struct {
		name             string
		table            *toolkit.Table
		config           *domains.TransformerConfig
		expectedFatal    bool
		expectedWarnings int
	}{
		{
			name: "Condition references existing columns",
			table: &toolkit.Table{
				Columns: []*toolkit.Column{
					{Name: "column1"},
					{Name: "column2"},
				},
			},
			config: &domains.TransformerConfig{
				When: "record.column1 == 'value' && record.column2 > 10",
			},
			expectedFatal:    false,
			expectedWarnings: 0,
		},
		{
			name: "Condition references non-existent column",
			table: &toolkit.Table{
				Columns: []*toolkit.Column{
					{Name: "column1"},
				},
			},
			config: &domains.TransformerConfig{
				When: "record.column1 == 'value' && record.column2 > 10",
			},
			expectedFatal:    true,
			expectedWarnings: 1,
		},
		{
			name: "No condition specified",
			table: &toolkit.Table{
				Columns: []*toolkit.Column{
					{Name: "column1"},
					{Name: "column2"},
				},
			},
			config: &domains.TransformerConfig{
				When: "",
			},
			expectedFatal:    false,
			expectedWarnings: 0,
		},
		{
			name: "Condition references raw_record namespace",
			table: &toolkit.Table{
				Columns: []*toolkit.Column{
					{Name: "column1"},
					{Name: "column2"},
				},
			},
			config: &domains.TransformerConfig{
				When: "raw_record.column1 == 'value' && raw_record.column2 > 10",
			},
			expectedFatal:    false,
			expectedWarnings: 0,
		},
		{
			name: "Condition references mixed namespaces with non-existent column",
			table: &toolkit.Table{
				Columns: []*toolkit.Column{
					{Name: "column1"},
				},
			},
			config: &domains.TransformerConfig{
				When: "record.column1 == 'value' && raw_record.column2 > 10",
			},
			expectedFatal:    true,
			expectedWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warnings := validateDoesInheritedConditionHaveAllColumns(tt.table, tt.config)
			assert.Equal(t, tt.expectedFatal, warnings.IsFatal())
			assert.Equal(t, tt.expectedWarnings, len(warnings))
		})
	}
}

func Test_getTableConstraints_exclusionConstraint(t *testing.T) {
	ctx := context.Background()
	connStr, cleanup, err := runPostgresContainer(ctx)
	require.NoError(t, err)
	defer cleanup()

	con, err := pgx.Connect(ctx, connStr)
	require.NoError(t, err)
	defer con.Close(ctx) // nolint: errcheck

	const schema = `
		CREATE TABLE test_exclusion (
			id INT,
			EXCLUDE USING btree (id WITH =)
		);
	`
	require.NoError(t, initTables(ctx, con, schema))

	tx, err := con.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx) // nolint: errcheck

	// Resolve the OID of the test table
	var tableOid toolkit.Oid
	err = tx.QueryRow(ctx,
		`SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = 'test_exclusion'`,
	).Scan(&tableOid)
	require.NoError(t, err)

	constraints, err := getTableConstraints(ctx, tx, tableOid, testContainerPgVersion*10000)
	require.NoError(t, err)

	var exclusionFound bool
	for _, c := range constraints {
		if c.Type() == toolkit.ExclusionConstraintType {
			exclusionFound = true
			break
		}
	}
	require.True(t, exclusionFound, "expected exclusion constraint to be present in result")
}

// runPostgresContainer starts a PostgreSQL container and returns the connection string
func runPostgresContainer(ctx context.Context) (string, func(), error) {
	return runPostgresContainerWithImage(ctx, testContainerImage)
}

// runPostgresContainerWithImage starts a PostgreSQL container using the requested image and returns
// the connection string. It allows tests that depend on version specific server behaviour to run
// against a PostgreSQL version other than the default one.
func runPostgresContainerWithImage(ctx context.Context, image string) (string, func(), error) {
	req := testcontainers.ContainerRequest{
		Image:        image,                              // Specify the PostgreSQL image
		ExposedPorts: []string{testContainerExposedPort}, // Expose the PostgreSQL port
		Env: map[string]string{
			"POSTGRES_USER":     testContainerUser,
			"POSTGRES_PASSWORD": testContainerPassword,
			"POSTGRES_DB":       testContainerDatabase,
		},
		WaitingFor: wait.ForSQL(testContainerExposedPort, "pgx", func(host string, port network.Port) string {
			return fmt.Sprintf(
				"postgres://%s:%s@%s:%s/%s?sslmode=disable",
				testContainerUser, testContainerPassword, host, port.Port(), testContainerDatabase,
			)
		}),
	}

	postgresContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		return "", nil, fmt.Errorf("failed to start PostgreSQL container: %w", err)
	}

	// Get the host and port for connecting to the container
	host, err := postgresContainer.Host(ctx)
	if err != nil {
		return "", nil, fmt.Errorf("failed to get container host: %w", err)
	}
	port, err := postgresContainer.MappedPort(ctx, testContainerPort)
	if err != nil {
		return "", nil, fmt.Errorf("failed to get container port: %w", err)
	}

	// Create the connection string
	connStr := fmt.Sprintf(
		"postgres://%s:%s@%s:%s/%s?sslmode=disable",
		testContainerUser, testContainerPassword, host, port.Port(), testContainerDatabase,
	)

	// Return the connection string and cleanup function
	return connStr, func() {
		_ = postgresContainer.Terminate(ctx)
	}, nil
}

func initTables(ctx context.Context, con *pgx.Conn, migration string) error {

	_, err := con.Exec(ctx, migration)
	return err
}

func transformerColumns(t *testing.T, table *entries.Table) []string {
	t.Helper()
	var res []string
	for _, tc := range table.TransformersContext {
		column, err := tc.StaticParameters["column"].RawValue()
		require.NoError(t, err)
		res = append(res, string(column))
	}
	return res
}
