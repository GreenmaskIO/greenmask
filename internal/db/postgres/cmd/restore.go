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

package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/greenmaskio/storages"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
	"gopkg.in/yaml.v3"

	"github.com/greenmaskio/greenmask/internal/db/postgres/pgrestore"
	"github.com/greenmaskio/greenmask/internal/db/postgres/restorers"
	"github.com/greenmaskio/greenmask/internal/db/postgres/storage"
	"github.com/greenmaskio/greenmask/internal/db/postgres/toc"
	"github.com/greenmaskio/greenmask/internal/db/postgres/utils"
	"github.com/greenmaskio/greenmask/internal/domains"
	"github.com/greenmaskio/greenmask/pkg/toolkit"
)

const (
	scriptPreDataSection  = "pre-data"
	scriptDataSection     = "data"
	scriptPostDataSection = "post-data"
)

const (
	preDataSection  = "pre-data"
	dataSection     = "data"
	postDataSection = "post-data"
)

const (
	scriptExecuteBefore = "before"
	scriptExecuteAfter  = "after"
)

const (
	jsonListFormat = "json"
	yamlListFormat = "yaml"
	textListFormat = "text"
)

const dependenciesCheckInterval = 15 * time.Millisecond

var (
	ErrTableDefinitionIsEmpty   = errors.New("table definition is empty: please re-dump the data using the latest version of greenmask if you want to use --inserts")
	ErrDatabaseNameIsEmptyInTOC = errors.New("database name is empty in TOC: cannot use --create option because of missing database name in TOC")
)

type restorationTask interface {
	Execute(ctx context.Context, conn utils.PGConnector) error
	DebugInfo() string
	GetEntry() *toc.Entry
}

type Restore struct {
	binPath    string
	dsn        string
	scripts    map[string][]pgrestore.Script
	pgRestore  *pgrestore.PgRestore
	restoreOpt *pgrestore.Options
	st         storages.Storager
	dumpIdList []int32
	tocObj     *toc.Toc
	tmpDir     string
	cfg        *domains.Restore
	metadata   *storage.Metadata
	mx         *sync.RWMutex

	preDataClenUpToc  string
	postDataClenUpToc string
	restoredDumpIds   map[int32]bool
	maintenanceDbName string
	// ignoredErrors are the errors the restore carried on after because
	// exit-on-error is off. Run returns them at the end. Guarded by mx.
	ignoredErrors []error
}

func NewRestore(
	binPath string, st storages.Storager, cfg *domains.Restore, s map[string][]pgrestore.Script, tmpDir string,
) *Restore {
	return &Restore{
		binPath:         binPath,
		st:              st,
		pgRestore:       pgrestore.NewPgRestore(binPath),
		restoreOpt:      &cfg.PgRestoreOptions,
		scripts:         s,
		tmpDir:          path.Join(tmpDir, fmt.Sprintf("%d", time.Now().UnixNano())),
		cfg:             cfg,
		metadata:        &storage.Metadata{},
		restoredDumpIds: make(map[int32]bool),
		mx:              &sync.RWMutex{},
	}
}

func (r *Restore) Run(ctx context.Context) error {
	defer r.prune()

	if err := r.readMetadata(ctx); err != nil {
		return fmt.Errorf("cannot read metadata: %w", err)
	}

	if err := r.prepare(ctx); err != nil {
		return fmt.Errorf("preparation error: %w", err)
	}

	if err := r.preFlightRestore(); err != nil {
		return fmt.Errorf("pre-flight stage restoration error: %w", err)
	}

	if err := r.preDataRestore(ctx); err != nil {
		return fmt.Errorf("pre-data stage restoration error: %w", err)
	}

	if err := r.dataRestore(ctx); err != nil {
		return fmt.Errorf("data stage restoration error: %w", err)
	}

	if err := r.postDataRestore(ctx); err != nil {
		return fmt.Errorf("post-data stage restoration error: %w", err)
	}

	return r.ignoredErrorsResult()
}

// ignoreError records an error the restore carries on after because
// exit-on-error is off.
func (r *Restore) ignoreError(err error) {
	log.Warn().Err(err).Msg("error ignored because exit-on-error is off")
	r.mx.Lock()
	r.ignoredErrors = append(r.ignoredErrors, err)
	r.mx.Unlock()
}

// ignoredErrorsResult logs each ignored error and returns a short error, or nil
// if there were none, so a restore that ran to the end despite errors exits with
// a non-zero code, as pg_restore does. The errors are logged at the end so they
// are not lost among pg_restore's output.
func (r *Restore) ignoredErrorsResult() error {
	r.mx.RLock()
	defer r.mx.RUnlock()
	if len(r.ignoredErrors) == 0 {
		return nil
	}
	for _, err := range r.ignoredErrors {
		log.Error().Err(err).Msg("ignored error")
	}
	return fmt.Errorf("restore finished with %d ignored error(s)", len(r.ignoredErrors))
}

// handlePgRestoreError decides whether a pg_restore failure for a section stops
// the restore. pg_restore exits with code 1 when it ignored errors and finished
// the section, which is recorded and does not stop the restore unless
// exit-on-error is on.
func (r *Restore) handlePgRestoreError(section string, err error) error {
	var exitErr *exec.ExitError
	if r.restoreOpt.ExitOnError || (errors.As(err, &exitErr) && exitErr.ExitCode() != 1) {
		return fmt.Errorf("cannot restore %s section using pg_restore: %w", section, err)
	}
	r.ignoreError(fmt.Errorf("pg_restore reported errors in the %s section: %w", section, err))
	return nil
}

// handleTaskError decides whether a failed restoration task stops the worker.
// A restorers.IgnoredError is recorded and the restore carries on.
func (r *Restore) handleTaskError(task restorationTask, id int, err error) error {
	var ignored *restorers.IgnoredError
	if !errors.As(err, &ignored) {
		return fmt.Errorf("unable to perform restoration task (worker %d restoring %s): %w", id, task.DebugInfo(), err)
	}
	r.ignoreError(fmt.Errorf("%s: %w", task.DebugInfo(), err))
	return nil
}

func (r *Restore) putDumpId(task restorationTask) {
	r.mx.Lock()
	r.restoredDumpIds[task.GetEntry().DumpId] = true
	r.mx.Unlock()
}

func (r *Restore) dependenciesAreRestored(deps []int32) bool {
	r.mx.RLock()
	defer r.mx.RUnlock()
	for _, id := range deps {
		if !r.restoredDumpIds[id] {
			return false
		}
	}
	return true
}

func (r *Restore) readMetadata(ctx context.Context) error {
	f, err := r.st.GetObject(ctx, MetadataJsonFileName)
	if err != nil {
		return fmt.Errorf("cannot open metadata file: %w", err)
	}
	if err := json.NewDecoder(f).Decode(r.metadata); err != nil {
		return fmt.Errorf("cannot decode metadata: %w", err)
	}
	return nil
}

// skippedSectionReason returns the option(s) that caused section to be
// skipped, or "" if the section is not skipped.
func (r *Restore) skippedSectionReason(section string) string {
	var reasons []string
	switch section {
	case preDataSection, postDataSection:
		if r.restoreOpt.DataOnly {
			reasons = append(reasons, "--data-only")
		}
	case dataSection:
		if r.restoreOpt.SchemaOnly {
			reasons = append(reasons, "--schema-only")
		}
	}
	if r.restoreOpt.Section != "" && r.restoreOpt.Section != section {
		reasons = append(reasons, "--section="+r.restoreOpt.Section)
	}
	return strings.Join(reasons, " and ")
}

// logSkippedSectionScripts warns when a skipped section has scripts
// configured, so they are not dropped silently.
func (r *Restore) logSkippedSectionScripts(section, reason string) {
	scripts := r.scripts[section]
	if len(scripts) == 0 {
		return
	}
	names := make([]string, 0, len(scripts))
	for _, script := range scripts {
		names = append(names, script.Name)
	}
	log.Warn().
		Str("section", section).
		Str("skipped_by", reason).
		Strs("scripts", names).
		Msg("section scripts skipped")
}

func (r *Restore) RunScripts(ctx context.Context, conn *pgx.Conn, section, when string) error {
	if section != scriptPreDataSection &&
		section != scriptDataSection && section != scriptPostDataSection {
		return fmt.Errorf(`unknown "section" value: %s`, section)
	}

	if r.scripts == nil {
		return nil
	}
	scripts, ok := r.scripts[section]
	if !ok {
		return nil
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("cannot start transaction: %w", err)
	}
	defer func() {
		if err := tx.Commit(ctx); err != nil {
			log.Warn().Err(err).Msgf("cannot commit transaction")
		}
	}()
	for _, script := range scripts {
		if script.When == when {
			log.Info().
				Str("section", section).
				Str("when", when).
				Str("script", script.Name).
				Msgf("executing script")
			if err := script.Execute(ctx, tx); err != nil {
				return fmt.Errorf(`cannot aply script "%s" %s %s section: %w`, script.Name, when, section, err)
			}
			log.Info().
				Str("section", section).
				Str("when", when).
				Str("script", script.Name).
				Msgf("script execution complete")
		}
	}
	return nil
}

func (r *Restore) prepare(ctx context.Context) error {
	if err := os.Mkdir(r.tmpDir, 0700); err != nil {
		return fmt.Errorf("error creating temp dir: %w", err)
	}

	if err := r.readTocDatFile(ctx); err != nil {
		return fmt.Errorf("read toc header: %w", err)
	}

	if r.restoreOpt.UseList != "" {
		// TODO: Implement toc entries ordering according to use-list
		log.Warn().Msgf("FIXME: Implement toc entries ordering according to use-list")
		if err := r.setRestoreList(r.restoreOpt.UseList, r.restoreOpt.ListFormat); err != nil {
			return fmt.Errorf("restore list parsing error: %w", err)
		}
	}

	if r.restoreOpt.Create {
		if r.tocObj.Header.ArchDbName == nil {
			return ErrDatabaseNameIsEmptyInTOC
		}

		targetDbName := *r.tocObj.Header.ArchDbName
		r.maintenanceDbName = r.restoreOpt.DbName
		if r.maintenanceDbName == "" {
			r.maintenanceDbName = "postgres"
		}

		dsn, err := r.restoreOpt.GetPgDSNFor(targetDbName)
		if err != nil {
			return fmt.Errorf("generate DSN: %w", err)
		}
		r.dsn = dsn

		r.restoreOpt.DbName = dsn
	} else {
		dsn, err := r.restoreOpt.GetPgDSN()
		if err != nil {
			return fmt.Errorf("generate DSN: %w", err)
		}
		r.dsn = dsn
	}
	return nil
}

func (r *Restore) readTocDatFile(ctx context.Context) error {
	tocFile, err := r.st.GetObject(ctx, "toc.dat")
	if err != nil {
		return fmt.Errorf("cannot open toc file: %w", err)
	}
	defer func() {
		if err := tocFile.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing toc file")
		}
	}()

	tocReader := toc.NewReader(tocFile)
	r.tocObj, err = tocReader.Read()
	if err != nil {
		return fmt.Errorf("unable to read toc file: %w", err)
	}
	return nil
}

func (r *Restore) preFlightRestore() error {
	// Create temp toc.dat file for pg_restore
	tmpTocPath := path.Join(r.tmpDir, "toc.dat")
	tmpTocFile, err := os.OpenFile(tmpTocPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
	if err != nil {
		return fmt.Errorf("error creating temp to file in tmpDir: %w", err)
	}
	defer func() {
		if err := tmpTocFile.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing temp toc file")
		}
	}()
	if err := toc.NewWriter(tmpTocFile).Write(r.tocObj); err != nil {
		return fmt.Errorf("error writing toc file to tmpDir: %w", err)
	}

	if r.dumpIdList != nil {
		if err := r.sortAndFilterEntriesByRestoreList(); err != nil {
			return fmt.Errorf("unable to sort entries by the provided list: %w", err)
		}
	}

	if len(r.restoreOpt.Schema) > 0 {
		for idx, name := range r.restoreOpt.Schema {
			r.restoreOpt.Schema[idx] = removeEscapeQuotes(name)
		}
	}

	if len(r.restoreOpt.Table) > 0 {
		for idx, name := range r.restoreOpt.Table {
			r.restoreOpt.Table[idx] = removeEscapeQuotes(name)
		}
	}

	if len(r.restoreOpt.ExcludeSchema) > 0 {
		for idx, name := range r.restoreOpt.ExcludeSchema {
			r.restoreOpt.ExcludeSchema[idx] = removeEscapeQuotes(name)
		}
	}

	return nil
}

func (r *Restore) sortAndFilterEntriesByRestoreList() error {
	sortedEntries := make([]*toc.Entry, len(r.dumpIdList))

	for idx, dumpId := range r.dumpIdList {
		foundIdx := slices.IndexFunc(r.tocObj.Entries, func(entry *toc.Entry) bool {
			return entry.DumpId == dumpId
		})
		if foundIdx == -1 {
			return fmt.Errorf("entry from provided list with dump id %d is not found", dumpId)
		}
		sortedEntries[idx] = r.tocObj.Entries[foundIdx]
	}
	r.tocObj.Entries = sortedEntries
	return nil
}

func (r *Restore) preDataRestore(ctx context.Context) error {
	// pg_dump has a limitation:
	//	If we want to use --cleanup command then this command must be performed for whole schema (--schema-only)
	//  without --section parameter. For avoiding cascade dropping we need to run pg_restore with --schema-only --clean
	//  and then remove all post-data objects manually. If we call pg_restore with --section=pre-data --clean then it
	//  causes errors because we need to drop post-data dependencies before dropping pre-data
	//
	//	In current implementation Greenmask modifies toc.dat file by removing create statement in post-data section
	//  and applies this toc.dat in the pre-data section restoration. The post-data restoration uses original
	//  (non modified) toc.dat file.

	// Do not restore this section if implicitly provided another section
	if reason := r.skippedSectionReason(preDataSection); reason != "" {
		r.logSkippedSectionScripts(preDataSection, reason)
		return nil
	}

	var conn *pgx.Conn
	var err error

	if !r.restoreOpt.Create {
		conn, err = openConn(ctx, r.dsn)
		if err != nil {
			return fmt.Errorf("cannot establish connection to db: %w", err)
		}
		defer func() {
			if conn != nil {
				if err := conn.Close(ctx); err != nil {
					log.Debug().Err(err).Msg("unable to close connection")
				}
			}
		}()

		// Execute PreData Before scripts
		// We cannot execute scripts on database before creation. So we should skip execution of PreData Before
		// scripts if --create is provided and execute them after database creation in pre-data section restoration.
		if err := r.RunScripts(ctx, conn, scriptPreDataSection, scriptExecuteBefore); err != nil {
			return err
		}
	}

	options := *r.restoreOpt

	if r.restoreOpt.Create {
		options.DbName = r.maintenanceDbName
		if r.restoreOpt.Section == "" {
			// When delegating database creation to pg_restore, we should not restrict sections
			// if we want the "DATABASE" entry (SectionNone) to be included for DROP/CREATE.
			// Instead, we use --schema-only and the neutralized TOC to skip post-data.
			options.SchemaOnly = true
			options.Section = ""
			var err error
			r.preDataClenUpToc, r.postDataClenUpToc, err = r.prepareCleanupToc()
			if err != nil {
				return fmt.Errorf("cannot prepare clean up toc: %w", err)
			}
			options.DirPath = r.preDataClenUpToc
		} else {
			options.DirPath = r.tmpDir
		}
	} else if r.restoreOpt.Clean && r.restoreOpt.Section == "" {
		// Handling parameters for --clean
		options.SchemaOnly = true

		// Build clean up toc for dropping dependant objects in post-data stage without restoration them
		// right now
		var err error
		r.preDataClenUpToc, r.postDataClenUpToc, err = r.prepareCleanupToc()
		if err != nil {
			return fmt.Errorf("cannot prepare clean up toc: %w", err)
		}
		options.DirPath = r.preDataClenUpToc
	} else {
		options.DirPath = r.tmpDir
		options.Section = "pre-data"
	}

	if err := r.pgRestore.Run(ctx, &options); err != nil {
		if err := r.handlePgRestoreError("pre-data", err); err != nil {
			return err
		}
	}

	if r.restoreOpt.Create {
		conn, err = openConn(ctx, r.dsn)
		if err != nil {
			return fmt.Errorf("cannot establish connection to db after creation: %w", err)
		}
		defer func() {
			if conn != nil {
				if err := conn.Close(ctx); err != nil {
					log.Debug().Err(err).Msg("unable to close connection")
				}
			}
		}()
		// Reset Create flag for subsequent stages
		r.restoreOpt.Create = false
	}

	// Execute PreData After scripts
	if err := r.RunScripts(ctx, conn, scriptPreDataSection, scriptExecuteAfter); err != nil {
		return err
	}

	return nil
}

// prepareCleanupToc - replaces create and drop statements in post-data section with a semicolon and stores in tmp directory.
//
// This function creates two separate modified TOC files because pg_restore's --clean option has limitations when used
// with --section. To work around this, we run pg_restore in the pre-data phase without section restrictions (to allow
// it to drop everything and handle dependencies correctly), but we use a "neutralized" TOC where post-data CREATE
// statements are replaced with a semicolon.
//
// We need two separate files (directories) because:
//  1. The Pre-data phase needs to DROP everything but only CREATE pre-data objects.
//  2. The Post-data phase needs to CREATE post-data objects, but it must NOT attempt to DROP them again using --clean,
//     as they were already dropped during the pre-data phase. Trying to drop them again might fail or cause issues
//     if the objects are already gone or have new dependencies.
func (r *Restore) prepareCleanupToc() (string, string, error) {
	preDataCleanUpToc := r.tocObj.Copy()
	postDataCleanUpToc := r.tocObj.Copy()

	// statementReplacements - replaces the original statement with a semicolon to "neuter" it.
	// This is done to avoid redundant or conflicting operations during phased restoration.
	// Note: This causes pg_restore to emit warnings when --if-exists is used:
	// "pg_restore: warning: could not find where to insert IF EXISTS in statement ";""
	// These warnings are harmless and expected.
	statementReplacements := ";"
	if r.restoreOpt.IfExists {
		log.Info().Msg("using neutralized TOC for phased restoration: pg_restore might emit harmless warnings about " +
			"IF EXISTS and \";\" statements - this is expected behavior")
	}

	for idx := range preDataCleanUpToc.Entries {
		preEntry := preDataCleanUpToc.Entries[idx]
		if preEntry.Section == toc.SectionPostData && preEntry.Defn != nil {
			preEntry.Defn = &statementReplacements
		}

		postEntry := postDataCleanUpToc.Entries[idx]
		if postEntry.Section == toc.SectionPostData && postEntry.DropStmt != nil {
			postEntry.DropStmt = &statementReplacements
		}
	}

	preDatadirName := path.Join(r.tmpDir, "pre_data_clean_up_toc")
	postDatadirName := path.Join(r.tmpDir, "post_data_clean_up_toc")

	// Pre-data section

	if err := os.Mkdir(preDatadirName, 0700); err != nil {
		return "", "", fmt.Errorf("cannot create pre-data clean up toc directory: %w", err)
	}

	f1, err := os.Create(path.Join(preDatadirName, "toc.dat"))
	if err != nil {
		return "", "", fmt.Errorf("cannot create clean up toc file: %w", err)
	}
	defer func() {
		if err := f1.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing clean up toc file")
		}
	}()

	if err = toc.NewWriter(f1).Write(preDataCleanUpToc); err != nil {
		return "", "", fmt.Errorf("cannot write clean up toc: %w", err)
	}

	// post-data section
	if err = os.Mkdir(postDatadirName, 0700); err != nil {
		return "", "", fmt.Errorf("cannot create post-data clean up toc directory: %w", err)
	}

	f2, err := os.Create(path.Join(postDatadirName, "toc.dat"))
	if err != nil {
		return "", "", fmt.Errorf("cannot create clean up toc file: %w", err)
	}
	defer func() {
		if err := f2.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing clean up toc file")
		}
	}()

	if err = toc.NewWriter(f2).Write(postDataCleanUpToc); err != nil {
		return "", "", fmt.Errorf("cannot write clean up toc: %w", err)
	}

	return preDatadirName, postDatadirName, nil
}

func (r *Restore) dataRestore(ctx context.Context) error {
	// Execute Data Before scripts

	// Do not restore this section if implicitly provided
	if reason := r.skippedSectionReason(dataSection); reason != "" {
		r.logSkippedSectionScripts(dataSection, reason)
		return nil
	}

	conn, err := openConn(ctx, r.dsn)
	if err != nil {
		return fmt.Errorf("cannot establish connection to db: %w", err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			log.Warn().Err(err).Msg("error closing connection")
		}
	}()

	if err = r.RunScripts(ctx, conn, scriptDataSection, scriptExecuteBefore); err != nil {
		return err
	}

	tasks := make(chan restorationTask, r.restoreOpt.Jobs)
	eg, gtx := errgroup.WithContext(ctx)

	for j := range r.restoreOpt.Jobs {
		eg.Go(func(id int) func() error {
			return func() error {
				return r.restoreWorker(gtx, tasks, id+1)
			}
		}(j))
	}

	eg.Go(r.taskPusher(gtx, tasks))

	if err := eg.Wait(); err != nil {
		return fmt.Errorf("at least one worker exited with error: %w", err)
	}

	// Execute Data After scripts
	if err := r.RunScripts(ctx, conn, scriptDataSection, scriptExecuteAfter); err != nil {
		return err
	}

	return nil
}

func (r *Restore) isNeedRestore(e *toc.Entry) bool {
	if *e.Desc == toc.TableDataDesc || *e.Desc == toc.SequenceSetDesc {

		if len(r.restoreOpt.ExcludeSchema) > 0 &&
			slices.Contains(r.restoreOpt.ExcludeSchema, removeEscapeQuotes(*e.Namespace)) {

			return false
		}

		if len(r.restoreOpt.Schema) > 0 &&
			!slices.Contains(r.restoreOpt.Schema, removeEscapeQuotes(*e.Namespace)) {

			return false
		}

		if len(r.restoreOpt.Table) > 0 &&
			!slices.Contains(r.restoreOpt.Table, removeEscapeQuotes(*e.Tag)) {

			return false
		}

		return true
	}

	return true
}

func (r *Restore) postDataRestore(ctx context.Context) error {
	// Execute Post Data Before scripts

	// Do not restore this section if implicitly provided
	if reason := r.skippedSectionReason(postDataSection); reason != "" {
		r.logSkippedSectionScripts(postDataSection, reason)
		return nil
	}

	conn, err := openConn(ctx, r.dsn)
	if err != nil {
		return fmt.Errorf("cannot establish connection to db: %w", err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			log.Warn().Err(err).Msg("error closing connection")
		}
	}()

	if err = r.RunScripts(ctx, conn, scriptPostDataSection, scriptExecuteBefore); err != nil {
		return err
	}

	options := *r.restoreOpt
	options.Section = "post-data"
	options.DirPath = r.tmpDir

	if r.postDataClenUpToc != "" {
		options.DirPath = r.postDataClenUpToc
	}

	if err = r.pgRestore.Run(ctx, &options); err != nil {
		if err := r.handlePgRestoreError("post-data", err); err != nil {
			return err
		}
	}

	if err = r.RunScripts(ctx, conn, scriptPostDataSection, scriptExecuteAfter); err != nil {
		return err
	}

	return nil
}

func (r *Restore) prune() {
	if err := os.RemoveAll(r.tmpDir); err != nil {
		log.Debug().Err(err).Msg("error deleting temp dir")
	}
}

func (r *Restore) logWarningsIfHasCycles() {
	if len(r.metadata.Cycles) == 0 {
		return
	}
	for _, cycle := range r.metadata.Cycles {
		log.Warn().
			Strs("cycle", cycle).
			Msg("cycle between tables is detected: cannot guarantee the order of restoration within cycle")
	}
}

func (r *Restore) sortTocEntriesInTopoOrder(entries []*toc.Entry) []*toc.Entry {
	r.logWarningsIfHasCycles()

	// Find data section entries - tables are sorted topologically
	sortedTablesEntries := make([]*toc.Entry, 0, len(entries))
	for _, dumpId := range r.metadata.DumpIdsOrder {
		idx := slices.IndexFunc(entries, func(entry *toc.Entry) bool {
			return entry.DumpId == dumpId
		})
		if idx == -1 {
			tableOid, ok := r.metadata.DumpIdsToTableOid[dumpId]
			if !ok {
				panic(fmt.Sprintf("table with dumpId %d is not found in dumpId to Oids map", dumpId))
			}
			skippedTableIdx := slices.IndexFunc(r.metadata.DatabaseSchema, func(t *toolkit.Table) bool {
				return t.Oid == tableOid
			})
			if skippedTableIdx == -1 {
				panic(fmt.Sprintf("table with oid %d is not found in DatabaseSchema", tableOid))
			}
			log.Debug().
				Int32("DumpId", dumpId).
				Str("SchemaName", r.metadata.DatabaseSchema[skippedTableIdx].Schema).
				Str("TableName", r.metadata.DatabaseSchema[skippedTableIdx].Name).
				Msg("table might be excluded from dump or it is a partitioned table (not partition itself): table is not found in dump entries")
			continue
		}
		sortedTablesEntries = append(sortedTablesEntries, entries[idx])
	}

	// Add non-table DATA section entries (like SEQUENCE SET, BLOBS, etc.)
	// These entries are not part of the dependency graph but must still be restored

	// Build a map of already added DumpIds for O(1) duplicate checking
	seenDumpIds := make(map[int32]bool, len(sortedTablesEntries))
	for _, entry := range sortedTablesEntries {
		seenDumpIds[entry.DumpId] = true
	}

	// Add non-table entries that haven't been added yet
	// Note: Not prefiltering entries as performance gain is negligible for typical dataset sizes (KISS)
	for _, entry := range entries {
		if entry.Desc != nil && *entry.Desc != toc.TableDataDesc {
			if !seenDumpIds[entry.DumpId] {
				sortedTablesEntries = append(sortedTablesEntries, entry)
				seenDumpIds[entry.DumpId] = true
			}
		}
	}

	// Add ACL entries when using --restore-in-order
	// ACL entries have Section == SectionNone (not SectionData) because they're metadata
	// They must be restored after data to ensure the objects they reference exist
	if r.tocObj != nil {
		for _, entry := range r.tocObj.Entries {
			if entry.Section == toc.SectionNone && entry.Desc != nil && *entry.Desc == toc.AclDesc {
				if !seenDumpIds[entry.DumpId] {
					sortedTablesEntries = append(sortedTablesEntries, entry)
					seenDumpIds[entry.DumpId] = true
				}
			}
		}
	}

	return sortedTablesEntries
}

// dependenciesToWait drops the dependencies that are never restored: a partitioned table, which has no data entry in
// older dumps, or a table left out by --table or --schema.
func dependenciesToWait(deps []int32, toRestore map[int32]struct{}) []int32 {
	return slices.DeleteFunc(slices.Clone(deps), func(id int32) bool {
		_, ok := toRestore[id]
		return !ok
	})
}

func (r *Restore) waitDependenciesAreRestore(ctx context.Context, deps []int32) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if r.dependenciesAreRestored(deps) {
			return nil
		}
		time.Sleep(dependenciesCheckInterval)
	}
}

func (r *Restore) taskPusher(ctx context.Context, tasks chan restorationTask) func() error {
	return func() error {
		defer close(tasks)
		tocEntries := getDataSectionTocEntries(r.tocObj.Entries)
		if r.restoreOpt.RestoreInOrder {
			tocEntries = r.sortTocEntriesInTopoOrder(tocEntries)
		}
		toRestore := make(map[int32]struct{}, len(tocEntries))
		for _, entry := range tocEntries {
			if r.isNeedRestore(entry) {
				toRestore[entry.DumpId] = struct{}{}
			}
		}
		for _, entry := range tocEntries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			if !r.isNeedRestore(entry) {
				continue
			}

			if r.restoreOpt.RestoreInOrder && r.restoreOpt.Jobs > 1 {
				deps := dependenciesToWait(r.metadata.DependenciesGraph[entry.DumpId], toRestore)
				if err := r.waitDependenciesAreRestore(ctx, deps); err != nil {
					return fmt.Errorf("cannot wait for dependencies are restored: %w", err)
				}
			}

			var task restorationTask
			if entry.Desc == nil {
				continue
			}
			switch *entry.Desc {
			case toc.TableDataDesc:
				if r.restoreOpt.Inserts || r.restoreOpt.OnConflictDoNothing || r.restoreOpt.OnConflictDoUpdate {
					t, err := r.getTableDefinitionFromMeta(entry.DumpId)
					if err != nil {
						return fmt.Errorf("cannot get table definition from meta: %w", err)
					}
					task = restorers.NewTableRestorerInsertFormat(
						entry, t, r.st, r.restoreOpt.ToDataSectionSettings(), r.cfg.ErrorExclusions,
						r.cfg.DoUpdateConstraints,
					)
				} else {
					task = restorers.NewTableRestorer(entry, r.st, r.restoreOpt.ToDataSectionSettings())
				}

			case toc.SequenceSetDesc:
				task = restorers.NewSequenceRestorer(entry)
			case toc.BlobsDesc:
				if r.restoreOpt.NoBlobs {
					// Skip blobs restoration
					log.Debug().
						Int32("DumpId", entry.DumpId).
						Msg("blobs restoration is skipped")
					continue
				}
				task = restorers.NewBlobsRestorer(entry, r.st, r.restoreOpt.Pgzip)
			case toc.AclDesc:
				// Skip ACL restoration if --no-privileges is set
				if r.restoreOpt.NoPrivileges {
					log.Debug().
						Int32("DumpId", entry.DumpId).
						Msg("ACL restoration is skipped due to --no-privileges")
					continue
				}
				task = restorers.NewAclRestorer(entry)
			}

			if task != nil {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case tasks <- task:
				}
			}

		}
		return nil
	}
}

func (r *Restore) getTableDefinitionFromMeta(dumpId int32) (*toolkit.Table, error) {
	tableOid, ok := r.metadata.DumpIdsToTableOid[dumpId]
	if !ok {
		return nil, ErrTableDefinitionIsEmpty
	}
	idx := slices.IndexFunc(r.metadata.DatabaseSchema, func(t *toolkit.Table) bool {
		return t.Oid == tableOid
	})
	if idx == -1 {
		panic(fmt.Sprintf("table with oid %d is not found in metadata", tableOid))
	}
	return r.metadata.DatabaseSchema[idx], nil
}

func (r *Restore) restoreWorker(ctx context.Context, tasks <-chan restorationTask, id int) error {
	// TODO: You should execute TX for each COPY stmt
	conn, err := openWorkerConn(ctx, r.dsn, id)
	if err != nil {
		return fmt.Errorf("cannot connect to server (worker %d): %w", id, err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			log.Warn().Err(err).Msgf("cannot close worker connection to DB")
		}
	}()

	for {
		var task restorationTask
		select {
		case <-ctx.Done():
			log.Debug().
				Int("workerId", id).
				Err(ctx.Err()).
				Msg("existed due to cancelled context")
			return ctx.Err()
		case task = <-tasks:
			if task == nil {
				return nil
			}
		}
		log.Debug().
			Int("workerId", id).
			Str("objectName", task.DebugInfo()).
			Msg("restoring")

		// Open new transaction for each task
		if err = task.Execute(ctx, utils.NewPGConn(conn)); err != nil {
			if err := r.handleTaskError(task, id, err); err != nil {
				return err
			}
		}
		r.putDumpId(task)
		log.Debug().
			Int("workerId", id).
			Str("objectName", task.DebugInfo()).
			Msgf("restoration complete")
	}
}

func (r *Restore) setRestoreList(fileName string, format string) (err error) {
	f, err := os.Open(fileName)
	if err != nil {
		return fmt.Errorf("unable to open list file: %w", err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing list file")
		}
	}()
	switch format {
	case textListFormat:
		r.dumpIdList, err = r.parseTextList(f)
	case yamlListFormat, jsonListFormat:
		r.dumpIdList, err = r.parseStructuredList(f, format)
	}
	return err
}

func (r *Restore) parseTextList(f *os.File) ([]int32, error) {
	const dumpIdGroup = 1
	var lineNumber int
	lineBuf := make([]byte, 0, 1024)
	buf := bytes.NewBuffer(lineBuf)
	lr := bufio.NewReader(f)
	pattern, err := regexp.Compile(`^\s*(?P<DumpIdSequence>\d+)\s*;.*$`)
	if err != nil {
		return nil, fmt.Errorf("cannot compile regexp: %s", err)
	}
	// res := make(map[int32]bool)
	var res []int32
	idx := 0
	for {
		line, isPrefix, err := lr.ReadLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return res, nil
			}
			return nil, fmt.Errorf("read line error: %w", err)
		}
		buf.Write(line)
		if isPrefix {
			continue
		}
		lineNumber++
		found := pattern.FindStringSubmatch(buf.String())
		if len(found) != 2 {
			log.Debug().
				Str("parser", "text list parser").
				Msgf("skipped line %d", lineNumber)
			buf.Reset()
			continue
		}
		dumpId, err := strconv.ParseInt(found[dumpIdGroup], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("cannot parse dumpId at line %d", lineNumber)
		}
		res = append(res, int32(dumpId))
		buf.Reset()
		idx++
	}
}

func (r *Restore) parseStructuredList(f *os.File, format string) ([]int32, error) {
	meta := &storage.Metadata{}

	switch format {
	case jsonListFormat:
		if err := json.NewDecoder(f).Decode(meta); err != nil {
			return nil, fmt.Errorf("metadata parsing error in json format: %w", err)
		}
	case yamlListFormat:
		if err := yaml.NewDecoder(f).Decode(meta); err != nil {
			return nil, fmt.Errorf("metadata parsing error in yaml format: %w", err)
		}
	default:
		return nil, fmt.Errorf("unknown format %s", format)
	}

	// Build entries by the provided list and create temporal file for pg_restore call

	r.restoreOpt.UseList = path.Join(r.tmpDir, "restoration.list")
	tmpListFile, err := os.Create(r.restoreOpt.UseList)
	if err != nil {
		return nil, fmt.Errorf("unable to create temporal use-list file: %w", err)
	}
	defer func() {
		if err := tmpListFile.Close(); err != nil {
			log.Warn().Err(err).Msg("error closing temp list file")
		}
	}()

	var res []int32
	for idx, entry := range meta.Entries {
		if entry.DumpId == 0 {
			return nil, fmt.Errorf("broken list file dumpId: must not be 0: entry number %d", idx)
		}
		res = append(res, entry.DumpId)
		_, err = fmt.Fprintf(tmpListFile, "%d; \n", entry.DumpId)
		if err != nil {
			return nil, fmt.Errorf("unable to write line into list file: %w", err)
		}
	}

	return res, nil
}

func removeEscapeQuotes(v string) string {
	if v[0] == '"' {
		v = v[1:]
	}
	if v[len(v)-1] == '"' {
		v = v[:len(v)-1]
	}
	return v
}

func getDataSectionTocEntries(tocEntries []*toc.Entry) []*toc.Entry {
	var dataSectionEntries []*toc.Entry
	for _, entry := range tocEntries {
		if entry.Section == toc.SectionData {
			dataSectionEntries = append(dataSectionEntries, entry)
		}
	}
	return dataSectionEntries
}
