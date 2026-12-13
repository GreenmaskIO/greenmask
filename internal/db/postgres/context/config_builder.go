package context

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rs/zerolog/log"

	"github.com/greenmaskio/greenmask/internal/db/postgres/entries"
	"github.com/greenmaskio/greenmask/internal/db/postgres/subset"
	"github.com/greenmaskio/greenmask/internal/db/postgres/transformers"
	transformersUtils "github.com/greenmaskio/greenmask/internal/db/postgres/transformers/utils"
	"github.com/greenmaskio/greenmask/internal/domains"
	"github.com/greenmaskio/greenmask/internal/utils"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
)

const (
	columnParameterName = "column"
	engineParameterName = "engine"
)

// transformersMapping - map dump object to transformation config from yaml. This uses for validation and building
// configuration for Tables
type transformersMapping struct {
	entry      *entries.Table
	columnName string
	attNum     int
	cfg        *domains.TransformerConfig
	index      int
}

// tableExistsQuery - map dump object to transformation config from yaml. This uses for validation and building
// configuration for Tables
type tableConfigMapping struct {
	entry  *entries.Table
	config *domains.Table
}

func (tcm *tableConfigMapping) hasTransformerWithApplyForReferences() bool {
	for _, tr := range tcm.config.Transformers {
		if tr.ApplyForReferences {
			return true
		}
	}
	return false
}

// ValidateAndBuildTableConfig - validates Tables, toolkit and their parameters. Builds config for Tables and returns
// ValidationWarnings that can be used for checking helpers in configuring and debugging transformation. Those
// may contain the schema affection warnings that would be useful for considering consistency
func validateAndBuildEntriesConfig(
	ctx context.Context, tx pgx.Tx, entries []*entries.Table, typeMap *pgtype.Map,
	cfg *domains.Dump, r *transformersUtils.TransformerRegistry,
	version int, types []*toolkit.Type, graph *subset.Graph,
) (toolkit.ValidationWarnings, error) {
	var warnings toolkit.ValidationWarnings
	// Validate that the Tables in config exist in the database
	tableConfigExistsWarns, err := validateConfigTables(ctx, tx, cfg.Transformation)
	warnings = append(warnings, tableConfigExistsWarns...)
	if err != nil {
		return nil, fmt.Errorf("cannot validate Tables: %w", err)
	}
	if tableConfigExistsWarns.IsFatal() {
		return tableConfigExistsWarns, nil
	}

	// Assign settings to the Tables using config received
	entriesWithTransformers, setConfigWarns, err := setConfigToEntries(ctx, tx, cfg.Transformation, entries, graph, r)
	if err != nil {
		return nil, fmt.Errorf("cannot get Tables entries config: %w", err)
	}
	warnings = append(warnings, setConfigWarns...)
	for _, cfgMapping := range entriesWithTransformers {
		// set subset conditions
		setSubsetConds(cfgMapping.entry, cfgMapping.config)
		// set query
		setQuery(cfgMapping.entry, cfgMapping.config)

		// Set global driver for the table
		driverWarnings, err := setGlobalDriverForTable(ctx, cfgMapping.entry, types)
		warnings = append(warnings, driverWarnings...)
		if err != nil {
			return nil, fmt.Errorf(
				"cannot set global driver for table %s.%s: %w",
				cfgMapping.entry.Schema, cfgMapping.entry.Name, err,
			)
		}
		enrichWarningsWithTableName(driverWarnings, cfgMapping.entry)
		if driverWarnings.IsFatal() {
			return driverWarnings, nil
		}

		// Compile when condition and set to the table entry
		whenCondWarns := compileAndSetWhenCondForTable(cfgMapping.entry, cfgMapping.config)
		enrichWarningsWithTableName(whenCondWarns, cfgMapping.entry)
		warnings = append(warnings, whenCondWarns...)
		if whenCondWarns.IsFatal() {
			return whenCondWarns, nil
		}

		// Set table constraints
		if err := setTableConstraints(ctx, tx, cfgMapping.entry, version); err != nil {
			return nil, fmt.Errorf(
				"cannot set table constraints for table %s.%s: %w",
				cfgMapping.entry.Schema, cfgMapping.entry.Name, err,
			)
		}

		// Set primary keys for the table
		if err := setTablePrimaryKeys(ctx, tx, cfgMapping.entry); err != nil {
			return nil, fmt.Errorf(
				"cannot set primary keys for table %s.%s: %w",
				cfgMapping.entry.Schema, cfgMapping.entry.Name, err,
			)
		}

		// Set column type overrides
		setColumnTypeOverrides(cfgMapping.entry, cfgMapping.config, typeMap)

		// Set transformers for the table
		transformersInitWarns, err := initAndSetupTransformers(ctx, cfgMapping.entry, cfgMapping.config, r)
		enrichWarningsWithTableName(transformersInitWarns, cfgMapping.entry)
		warnings = append(warnings, transformersInitWarns...)
		if err != nil {
			return nil, fmt.Errorf(
				"cannot initialise and set transformers for table %s.%s: %w",
				cfgMapping.entry.Schema, cfgMapping.entry.Name, err,
			)
		}
	}

	return warnings, nil
}

// validateConfigTables - validates that the Tables in the config exist in the database. This function iterate through
// the Tables in the config and validates each of them
func validateConfigTables(
	ctx context.Context, tx pgx.Tx, cfg []*domains.Table,
) (toolkit.ValidationWarnings, error) {
	var totalWarnings toolkit.ValidationWarnings
	for _, t := range cfg {
		warnings, err := validateTableExists(ctx, tx, t)
		if err != nil {
			return nil, fmt.Errorf("cannot validate table %s.%s: %w", t.Name, t.Schema, err)
		}
		totalWarnings = append(totalWarnings, warnings...)
	}
	return totalWarnings, nil
}

// validateTableExists - validates that the table exists in the database. Returns validation warnings with error
// severity if the table does not exist
func validateTableExists(
	ctx context.Context, tx pgx.Tx, t *domains.Table,
) (toolkit.ValidationWarnings, error) {
	var exists bool
	var warnings toolkit.ValidationWarnings

	row := tx.QueryRow(ctx, tableExistsQuery, t.Schema, t.Name)
	if err := row.Scan(&exists); err != nil {
		return nil, fmt.Errorf("cannot scan table: %w", err)
	}

	if !exists {
		warnings = append(warnings, toolkit.NewValidationWarning().
			SetMsgf("table is not found").
			SetSeverity(toolkit.ErrorValidationSeverity).
			AddMeta("Schema", t.Schema).
			AddMeta("TableName", t.Name),
		)
	}
	return warnings, nil
}

// findTablesWithTransformers - finds Tables with transformers in the config and returns them as a slice of
// tableConfigMapping
func findTablesWithTransformers(
	cfg []*domains.Table, tables []*entries.Table,
) []*tableConfigMapping {
	var entriesWithTransformers []*tableConfigMapping
	for _, entry := range tables {
		idx := slices.IndexFunc(cfg, func(table *domains.Table) bool {
			return (table.Name == entry.Name || fmt.Sprintf(`"%s"`, table.Name) == entry.Name) &&
				(table.Schema == entry.Schema || fmt.Sprintf(`"%s"`, table.Schema) == entry.Schema)
		})
		if idx != -1 {
			entriesWithTransformers = append(entriesWithTransformers, &tableConfigMapping{
				entry:  entry,
				config: cfg[idx],
			})
		}
	}
	return entriesWithTransformers
}

// setConfigToEntries - assigns the config to the tables. A table can get several mappings: from the tables it
// references, from its partitioned parent and from its own config. subset_conds, query and when are taken from the
// last mapping of a table, so its own config goes last, whatever order the tables were created in.
func setConfigToEntries(
	ctx context.Context, tx pgx.Tx, cfg []*domains.Table, tables []*entries.Table, g *subset.Graph,
	r *transformersUtils.TransformerRegistry,
) ([]*tableConfigMapping, toolkit.ValidationWarnings, error) {
	var refs, inherited, own []*tableConfigMapping
	var warnings toolkit.ValidationWarnings
	for _, tcm := range findTablesWithTransformers(cfg, tables) {
		if tcm.hasTransformerWithApplyForReferences() {
			// Foreign keys reference the partitioned table, not its partitions, so a partition can't apply its transformer to them
			var isPartition bool
			if err := tx.QueryRow(ctx, "SELECT relispartition FROM pg_class WHERE oid = $1", tcm.entry.Oid).
				Scan(&isPartition); err != nil {
				return nil, nil, fmt.Errorf("check partition: %w", err)
			}
			if isPartition {
				warnings = append(warnings, toolkit.NewValidationWarning().
					SetMsg("apply_for_references is not supported on a partition: set it on the partitioned table with apply_for_inherited").
					AddMeta("SchemaName", tcm.entry.Schema).
					AddMeta("TableName", tcm.entry.Name).
					SetSeverity(toolkit.ErrorValidationSeverity),
				)
				continue
			}
			// If table has transformer with apply_for_references, then we need to find all reference tables
			// and add them to the list
			ok, checkWarns := checkApplyForReferenceMetRequirements(tcm, r)
			if !ok {
				warnings = append(warnings, checkWarns...)
				continue
			}
			refTables, warns := getRefTables(tcm.entry, tcm.config, g, cfg, r)
			warnings = append(warnings, warns...)
			refs = append(refs, refTables...)
		}
		if tcm.entry.RelKind != 'p' {
			// If table is not partitioned, simply append it to the result
			own = append(own, tcm)
			continue
		}
		// If the table is partitioned, then we need to find all children and remove parent from the list
		if !tcm.config.ApplyForInherited {
			warnings = append(warnings, toolkit.NewValidationWarning().
				SetMsg("the table is partitioned use apply_for_inherited").
				AddMeta("SchemaName", tcm.entry.Schema).
				AddMeta("TableName", tcm.entry.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
			)
			continue
		}
		inhTab, err := setupConfigForPartitionedTableChildren(ctx, tx, tcm, tables, cfg)
		if err != nil {
			return nil, nil, fmt.Errorf("cannot setup config for partitioned table children: %w", err)
		}
		inherited = append(inherited, inhTab...)
	}
	return slices.Concat(refs, inherited, own), warnings, nil
}

func getRefTables(
	rootTable *entries.Table, rootTableCfg *domains.Table, graph *subset.Graph, allTrans []*domains.Table,
	r *transformersUtils.TransformerRegistry,
) ([]*tableConfigMapping, toolkit.ValidationWarnings) {
	var res []*tableConfigMapping
	rootTrans := collectRootTransformers(rootTable, rootTableCfg, r)

	// Start DFS traversal from the root table
	// visited tracks (EdgeID -> TransformerMappingIndex) to prevent infinite loops
	// while allowing visiting the same table multiple times through different edges
	// or different transformers.
	visited := make(map[int]map[int]struct{})
	// activeMappings tracks which transformers from the ROOT table are currently being propagated,
	// keyed by the current table's PK column index.
	activeMappings := make(map[int][]*transformersMapping)
	for i, rt := range rootTrans {
		rt.index = i
		activeMappings[rt.attNum] = append(activeMappings[rt.attNum], rt)
	}
	warnings := buildRefsWithEndToEndDfs(
		rootTable, rootTableCfg, rootTrans, graph, allTrans, &res, visited, activeMappings,
	)

	return res, warnings
}

// buildRefsWithEndToEndDfs performs depth-first search to apply transformations to child tables
// based on the root transformers mapping and graph structure, avoiding cycles.
// activeMappings tracks the mappings of current table's PK indices to the original root transformers.
func buildRefsWithEndToEndDfs(
	table *entries.Table, rootTableCfg *domains.Table, rootTrans []*transformersMapping,
	graph *subset.Graph, allTrans []*domains.Table,
	res *[]*tableConfigMapping, visited map[int]map[int]struct{},
	activeMappings map[int][]*transformersMapping) toolkit.ValidationWarnings {

	if len(activeMappings) == 0 {
		return nil
	}

	rg := graph.ReversedGraph()
	tableIdx := findTableIndex(graph, table)
	if tableIdx == -1 {
		return toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetSeverity(toolkit.WarningValidationSeverity).
				AddMeta("SchemaName", table.Schema).
				AddMeta("TableName", table.Name).
				SetMsg("transformer inheritance for ref: cannot find table in the graph: table will be ignored"),
		}
	}

	var warnings toolkit.ValidationWarnings
	for _, r := range rg[tableIdx] {

		// Calculate active mappings for child table to continue propagation.
		// We map transformed columns from parent's PK to child's FK, and check if those
		// child columns are also part of child's PK to allow further end-to-end propagation.
		childActiveMappings := make(map[int][]*transformersMapping)
		childTable := r.To().Table()
		fkKeys := r.To().Keys()
		for parentIdx, trans := range activeMappings {
			// child FK column at parentIdx represents the same data as parent PK at parentIdx.
			childColName := fkKeys[parentIdx].Name
			// Only a column that is part of child's PK can be referenced further.
			j := slices.Index(childTable.PrimaryKey, childColName)
			if j == -1 {
				continue
			}
			if trans = excludeTakenOverByChild(trans, allTrans, childTable, childColName); len(trans) > 0 {
				childActiveMappings[j] = trans
			}
		}

		// Every table that references a transformed column gets the transformer, at any depth.
		ws := processReference(r, rootTableCfg, allTrans, res, activeMappings, visited)
		warnings = append(warnings, ws...)

		if len(childActiveMappings) == 0 {
			continue
		}

		ws = buildRefsWithEndToEndDfs(
			childTable, rootTableCfg, rootTrans, graph, allTrans, res, visited, childActiveMappings,
		)
		warnings = append(warnings, ws...)
	}
	return warnings
}

// excludeTakenOverByChild drops the transformers that the child table configures itself with
// apply_for_references: the child propagates them as a root, so going on would apply them twice.
func excludeTakenOverByChild(
	trans []*transformersMapping, allTrans []*domains.Table, childTable *entries.Table, childColName string,
) []*transformersMapping {
	var res []*transformersMapping
	for _, tr := range trans {
		found, conf := checkTransformerAlreadyExists(
			allTrans, childTable.Schema, childTable.Name, tr.cfg.Name, childColName,
		)
		if found && conf.ApplyForReferences {
			continue
		}
		res = append(res, tr)
	}
	return res
}

// collectRootTransformers gathers the root table's transformers that are allowed to apply for references.
func collectRootTransformers(
	rootTable *entries.Table, rootTableCfg *domains.Table, r *transformersUtils.TransformerRegistry,
) []*transformersMapping {
	var rootTransformersMapping []*transformersMapping
	for _, tr := range rootTableCfg.Transformers {
		if !tr.ApplyForReferences {
			continue
		}
		if allowed, _ := isTransformerAllowedToApplyForReferences(tr, r); !allowed {
			continue
		}
		idx := slices.Index(rootTable.PrimaryKey, string(tr.Params[columnParameterName]))
		if idx == -1 {
			continue
		}
		rootTransformersMapping = append(rootTransformersMapping, &transformersMapping{
			entry:      rootTable,
			columnName: string(tr.Params[columnParameterName]),
			attNum:     idx,
			cfg:        tr,
		})
	}
	return rootTransformersMapping
}

// findTableIndex locates the index of a table in the graph by name and schema
func findTableIndex(graph *subset.Graph, table *entries.Table) int {
	return slices.IndexFunc(graph.GetTables(), func(t *entries.Table) bool {
		return (table.Name == t.Name || fmt.Sprintf(`"%s"`, table.Name) == t.Name) &&
			(table.Schema == t.Schema || fmt.Sprintf(`"%s"`, table.Schema) == t.Schema)
	})
}

func validateDoesInheritedConditionHaveAllColumns(
	t *toolkit.Table, cfg *domains.TransformerConfig,
) toolkit.ValidationWarnings {
	// First find all the columns in when condition by using regexp.
	// They can be found by looking for the pattern `record.column_name` or `raw_record.column_name`
	if cfg.When == "" {
		return nil // No condition means all columns are considered
	}
	re := regexp.MustCompile(`(?:record|raw_record)\.([a-zA-Z_][a-zA-Z0-9_]*)`)
	matches := re.FindAllStringSubmatch(cfg.When, -1)
	if len(matches) == 0 {
		return nil // No columns found in the condition means all columns are considered
	}
	var warnings toolkit.ValidationWarnings
	for _, match := range matches {
		if len(match) < 2 {
			continue // Skip if no column name is captured
		}
		colName := match[1]
		if !slices.ContainsFunc(t.Columns, func(c *toolkit.Column) bool {
			return c.Name == colName
		}) {
			warnings = append(warnings, toolkit.NewValidationWarning().
				SetMsgf(
					"cannot inherit condition: column %s not found in table %s.%s",
					colName, t.Schema, t.Name,
				).
				SetSeverity(toolkit.ErrorValidationSeverity).
				AddMeta("SchemaName", t.Schema).
				AddMeta("TableName", t.Name).
				AddMeta("ColumnName", colName),
			)
		}
	}
	return warnings // All columns in the condition are found in the table
}

// processReference applies transformers to the reference table if it matches criteria.
// It uses activeMappings and visited set to ensure that only the intended transformations
// derived from the parent table are applied, and that we don't enter infinite loops.
func processReference(
	r *subset.Edge, rootTableCfg *domains.Table,
	allTrans []*domains.Table, res *[]*tableConfigMapping,
	activeMappings map[int][]*transformersMapping, visited map[int]map[int]struct{},
) toolkit.ValidationWarnings {
	var warnings toolkit.ValidationWarnings
	for parentIdx, trans := range activeMappings {
		for _, rootTr := range trans {
			// Cycle detection and over-processing prevention
			if _, ok := visited[r.ID()]; !ok {
				visited[r.ID()] = make(map[int]struct{})
			}
			if _, ok := visited[r.ID()][rootTr.index]; ok {
				continue
			}
			visited[r.ID()][rootTr.index] = struct{}{}

			// Get the primary key column name of the root table
			fkKeys := r.To().Keys()
			refColName := fkKeys[parentIdx].Name

			found, conf := checkTransformerAlreadyExists(
				allTrans, r.To().Table().Schema, r.To().Table().Name, rootTr.cfg.Name, refColName,
			)
			if found {
				log.Info().
					Str("TransformerName", rootTr.cfg.Name).
					Str("ParentTableSchema", rootTableCfg.Schema).
					Str("ParentTableName", rootTableCfg.Name).
					Str("ChildTableSchema", r.To().Table().Schema).
					Str("ChildTableName", r.To().Table().Name).
					Str("ChildColumnName", refColName).
					Any("TransformerConfig", conf).
					Msg("skipping apply transformer for reference: found manually configured transformer")
				continue
			}

			trConf := rootTr.cfg.Clone()
			trConf.Params["column"] = toolkit.ParamsValue(refColName)

			// Inherit the when condition from the parent transformer
			if rootTr.cfg.When != "" {
				// Replace the parent table name with the child table name in the when condition
				whenCondition := rootTr.cfg.When
				// Replace column references in the when condition for both record namespaces
				whenCondition = strings.ReplaceAll(whenCondition,
					fmt.Sprintf("%s.%s", toolkit.TransformationConditionNamespaceRecord, rootTr.columnName),
					fmt.Sprintf("%s.%s", toolkit.TransformationConditionNamespaceRecord, refColName))
				whenCondition = strings.ReplaceAll(whenCondition,
					fmt.Sprintf("%s.%s", toolkit.TransformationConditionNamespaceRawRecord, rootTr.columnName),
					fmt.Sprintf("%s.%s", toolkit.TransformationConditionNamespaceRawRecord, refColName))
				trConf.When = whenCondition
			}

			ws := validateDoesInheritedConditionHaveAllColumns(r.To().Table().Table, trConf)
			warnings = append(warnings, ws...)

			colTypeOverride := getColumnTypeOverride(rootTableCfg, rootTr.columnName)
			addTransformerToReferenceTable(r, trConf, colTypeOverride, res)
		}
	}
	return warnings
}

// addTransformerToReferenceTable adds the transformer configuration to the reference table in the results
func addTransformerToReferenceTable(
	r *subset.Edge, trConf *domains.TransformerConfig,
	colTypeOverride map[string]string, res *[]*tableConfigMapping,
) {
	refTableIdx := slices.IndexFunc(*res, func(tcm *tableConfigMapping) bool {
		return tcm.entry.Name == r.To().Table().Name && tcm.entry.Schema == r.To().Table().Schema
	})
	if refTableIdx != -1 {
		(*res)[refTableIdx].config.Transformers = append((*res)[refTableIdx].config.Transformers, trConf)
	} else {
		*res = append(*res, &tableConfigMapping{
			entry: r.To().Table(),
			config: &domains.Table{
				Schema:              r.To().Table().Schema,
				Name:                r.To().Table().Name,
				Transformers:        []*domains.TransformerConfig{trConf},
				ColumnsTypeOverride: colTypeOverride,
			},
		})
	}
}

// getColumnTypeOverride retrieves column type overrides for foreign key columns, if specified
func getColumnTypeOverride(rootTableCfg *domains.Table, columnName string) map[string]string {
	colTypeOverride := make(map[string]string)
	if rootTableCfg.ColumnsTypeOverride != nil && rootTableCfg.ColumnsTypeOverride[columnName] != "" {
		colTypeOverride[columnName] = rootTableCfg.ColumnsTypeOverride[columnName]
	}
	return colTypeOverride
}

func findPartitionsOfPartitionedTable(ctx context.Context, tx pgx.Tx, t *toolkit.Table) ([]toolkit.Oid, error) {
	log.Debug().
		Str("TableSchema", t.Schema).
		Str("TableName", t.Name).
		Msg("table is partitioned: gathering all partitions and creating dumping tasks")
	// Get list of inherited Tables
	var parts []toolkit.Oid

	rows, err := tx.Query(ctx, TableGetChildPatsQuery, t.Oid)
	if err != nil {
		return nil, fmt.Errorf("error executing TableGetChildPatsQuery: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var pt toolkit.Oid
		if err = rows.Scan(&pt); err != nil {
			return nil, fmt.Errorf("error scanning TableGetChildPatsQuery: %w", err)
		}
		parts = append(parts, pt)
	}

	return parts, nil
}

func setSubsetConds(t *entries.Table, cfg *domains.Table) {
	t.SubsetConds = escapeSubsetConds(cfg.SubsetConds)
}

func setQuery(t *entries.Table, cfg *domains.Table) {
	t.Query = cfg.Query
}

func setGlobalDriverForTable(
	ctx context.Context, t *entries.Table, types []*toolkit.Type,
) (toolkit.ValidationWarnings, error) {
	driver, driverWarnings, err := toolkit.NewDriver(
		t.Table, types, toolkit.WithTimestamptzLocation(utils.TimezoneFromCtx(ctx)),
	)
	if err != nil {
		return nil, fmt.Errorf("cannot initialise driver: %w", err)
	}
	if driverWarnings.IsFatal() {
		return driverWarnings, nil
	}
	t.Driver = driver
	return driverWarnings, nil
}

func compileAndSetWhenCondForTable(
	t *entries.Table, cfg *domains.Table,
) toolkit.ValidationWarnings {
	mata := map[string]any{
		"TableSchema": t.Schema,
		"TableName":   t.Name,
	}
	when, whenWarns := toolkit.NewWhenCond(cfg.When, t.Driver, mata)
	if whenWarns.IsFatal() {
		return whenWarns
	}
	t.When = when
	return whenWarns
}

func setTableConstraints(
	ctx context.Context, tx pgx.Tx, t *entries.Table, version int,
) (err error) {
	t.Constraints, err = getTableConstraints(ctx, tx, t.Oid, version)
	if err != nil {
		return fmt.Errorf("cannot get table constraints: %w", err)
	}
	return nil
}

func setTablePrimaryKeys(ctx context.Context, tx pgx.Tx, t *entries.Table,
) (err error) {
	t.PrimaryKey, err = getPrimaryKeyColumns(ctx, tx, t.Oid)
	if err != nil {
		return fmt.Errorf("unable to collect primary key columns: %w", err)
	}
	return nil
}

func setColumnTypeOverrides(
	t *entries.Table, cfg *domains.Table, typeMap *pgtype.Map,
) {
	if cfg.ColumnsTypeOverride == nil {
		return
	}
	for _, c := range t.Columns {
		overridingType, ok := cfg.ColumnsTypeOverride[c.Name]
		if ok {
			c.OverrideType(
				overridingType,
				getTypeOidByName(overridingType, typeMap),
				getTypeSizeByeName(overridingType),
			)
		}
	}
}

func enrichWarningsWithTableName(warns toolkit.ValidationWarnings, t *entries.Table) {
	for _, w := range warns {
		w.AddMeta("SchemaName", t.Schema).
			AddMeta("TableName", t.Name)
	}
}

func enrichWarningsWithTransformerName(warns toolkit.ValidationWarnings, n string) {
	for _, w := range warns {
		w.AddMeta("TransformerName", n)
	}
}

func initAndSetupTransformers(ctx context.Context, t *entries.Table, cfg *domains.Table, r *transformersUtils.TransformerRegistry,
) (toolkit.ValidationWarnings, error) {
	var warnings toolkit.ValidationWarnings
	if len(cfg.Transformers) == 0 {
		return nil, nil
	}
	for _, tc := range cfg.Transformers {
		transformationCtx, initWarnings, err := initTransformer(ctx, t.Driver, tc, r)
		enrichWarningsWithTransformerName(initWarnings, tc.Name)
		if err != nil {
			return initWarnings, err
		}
		warnings = append(warnings, initWarnings...)
		t.TransformersContext = append(t.TransformersContext, transformationCtx)
	}
	return warnings, nil
}

func checkApplyForReferenceMetRequirements(
	tcm *tableConfigMapping, r *transformersUtils.TransformerRegistry,
) (bool, toolkit.ValidationWarnings) {
	warnings := toolkit.ValidationWarnings{}
	for _, tr := range tcm.config.Transformers {
		if !tr.ApplyForReferences {
			continue
		}
		allowed, w := isTransformerAllowedToApplyForReferences(tr, r)
		if !allowed {
			warnings = append(warnings, w...)
		}
	}
	return !warnings.IsFatal(), warnings
}

// isTransformerAllowedToApplyForReferences - checks if the transformer is allowed to apply for references
// and if the engine parameter is hash and required
func isTransformerAllowedToApplyForReferences(
	cfg *domains.TransformerConfig, r *transformersUtils.TransformerRegistry,
) (bool, toolkit.ValidationWarnings) {
	td, ok := r.Get(cfg.Name)
	if !ok {
		return false, toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetMsg("transformer not found").
				AddMeta("TransformerName", cfg.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
		}
	}
	allowApplyForReferenced, ok := td.Properties.GetMeta(transformers.AllowApplyForReferenced)
	if !ok {
		return false, toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetMsg("transformer does not support apply for references").
				AddMeta("TransformerName", cfg.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
		}
	}
	allowApplyForReferencedBool, ok := allowApplyForReferenced.(bool)
	if !ok || !allowApplyForReferencedBool {
		return false, toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetMsg(
					"cannot apply transformer for references: transformer does not support apply for references",
				).
				AddMeta("TransformerName", cfg.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
		}
	}
	requireHashEngineParameter, ok := td.Properties.GetMeta(transformers.RequireHashEngineParameter)
	if !ok {
		return true, nil
	}
	requireHashEngineParameterBool, ok := requireHashEngineParameter.(bool)
	if !ok {
		return false, toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetMsg("transformer does not support apply for references").
				AddMeta("TransformerName", cfg.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
		}
	}
	if !requireHashEngineParameterBool {
		return true, nil
	}
	if string(cfg.Params[engineParameterName]) != transformers.HashEngineParameterName {
		return false, toolkit.ValidationWarnings{
			toolkit.NewValidationWarning().
				SetMsg("cannot apply transformer for references: engine parameter is not hash").
				AddMeta("TransformerName", cfg.Name).
				SetSeverity(toolkit.ErrorValidationSeverity),
		}
	}
	return true, nil
}

func checkTransformerAlreadyExists(
	conf []*domains.Table, schemaName, tableName, tranName, tColumn string,
) (bool, *domains.TransformerConfig) {
	for _, c := range conf {
		if c.Name == tableName && c.Schema == schemaName {
			for _, tr := range c.Transformers {
				if tr.Name == tranName && string(tr.Params[columnParameterName]) == tColumn {
					return true, tr
				}
			}
		}
	}
	return false, nil
}

func setupConfigForPartitionedTableChildren(
	ctx context.Context, tx pgx.Tx, parentTcm *tableConfigMapping, tables []*entries.Table, cfg []*domains.Table,
) ([]*tableConfigMapping, error) {
	parts, err := findPartitionsOfPartitionedTable(ctx, tx, parentTcm.entry.Table)
	if err != nil {
		return nil, fmt.Errorf(
			"cannot find partitions of the table %s.%s: %w",
			parentTcm.entry.Schema, parentTcm.entry.Name, err,
		)
	}
	var res []*tableConfigMapping
	for _, pt := range parts {
		idx := slices.IndexFunc(tables, func(table *entries.Table) bool {
			return table.Oid == pt
		})
		if idx == -1 {
			log.Debug().Msg("table might be excluded: table not found in selected tables")
			continue
		}
		e := tables[idx]
		e.RootPtName = parentTcm.entry.Name
		e.RootPtSchema = parentTcm.entry.Schema
		e.RootPtOid = parentTcm.entry.Oid
		e.Columns = parentTcm.entry.Columns
		// Check table already has transformers. If so print message that they will be merged
		cfgIdx := slices.IndexFunc(cfg, func(table *domains.Table) bool {
			return (table.Name == e.Name || fmt.Sprintf(`"%s"`, table.Name) == e.Name) &&
				(table.Schema == e.Schema || fmt.Sprintf(`"%s"`, table.Schema) == e.Schema)
		})
		if cfgIdx != -1 {
			log.Info().
				Str("ParentTableSchema", parentTcm.entry.Schema).
				Str("ParentTableName", parentTcm.entry.Name).
				Str("ChildTableSchema", e.Schema).
				Str("ChildTableName", e.Name).
				Any("ChildTableConfig", cfg[cfgIdx].Transformers).
				Msg("config will be merged: found manually defined transformers on the partitioned table")
		}
		res = append(res, &tableConfigMapping{
			entry:  e,
			config: parentTcm.config,
		})
	}
	return res, nil
}
