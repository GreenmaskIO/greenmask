package restorers

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"

	"github.com/stretchr/testify/mock"

	"github.com/greenmaskio/greenmask/internal/db/postgres/pgrestore"
	"github.com/greenmaskio/greenmask/internal/db/postgres/toc"
	"github.com/greenmaskio/greenmask/internal/db/postgres/utils"
	"github.com/greenmaskio/greenmask/internal/utils/testutils"
)

func (s *restoresSuite) Test_TableRestorer_check_triggers_errors() {
	s.Run("check triggers causes error by default", func() {
		// Given
		ctx := context.Background()
		schemaName := "public"
		tableName := "orders"
		fileName := "test_table"
		copyStmt := "COPY orders (id, user_id, order_amount, raise_error) FROM stdin;"
		entry := &toc.Entry{
			Namespace: &schemaName,
			Tag:       &tableName,
			FileName:  &fileName,
			CopyStmt:  &copyStmt,
		}
		data := "3\t1\t100.50\tTest exception\n"
		buf := new(bytes.Buffer)
		gzData := gzip.NewWriter(buf)
		_, err := gzData.Write([]byte(data))
		s.Require().NoError(err)
		err = gzData.Flush()
		s.Require().NoError(err)
		err = gzData.Close()
		s.Require().NoError(err)
		objSrc := &readCloserMock{Buffer: buf}

		st := new(testutils.StorageMock)
		st.On("GetObject", ctx, mock.Anything).Return(objSrc, nil)
		opt := &pgrestore.DataSectionSettings{
			ExitOnError: true,
		}
		tr := NewTableRestorer(entry, st, opt)

		conn, err := s.GetConnectionWithUser(ctx, s.nonSuperUser, s.nonSuperUserPassword)
		s.Require().NoError(err)
		err = tr.Execute(ctx, utils.NewPGConn(conn))
		s.Require().ErrorContains(err, "Test exception  (code P0001)")
	})

	s.Run("disable triggers", func() {
		ctx := context.Background()
		schemaName := "public"
		tableName := "orders"
		fileName := "test_table"
		copyStmt := "COPY orders (id, user_id, order_amount, raise_error) FROM stdin;"
		entry := &toc.Entry{
			Namespace: &schemaName,
			Tag:       &tableName,
			FileName:  &fileName,
			CopyStmt:  &copyStmt,
		}
		data := "4\t1\t100.50\tTest exception\n"
		buf := new(bytes.Buffer)
		gzData := gzip.NewWriter(buf)
		_, err := gzData.Write([]byte(data))
		s.Require().NoError(err)
		err = gzData.Flush()
		s.Require().NoError(err)
		err = gzData.Close()
		s.Require().NoError(err)
		objSrc := &readCloserMock{Buffer: buf}

		st := new(testutils.StorageMock)
		st.On("GetObject", ctx, mock.Anything).Return(objSrc, nil)
		opt := &pgrestore.DataSectionSettings{
			ExitOnError:     true,
			DisableTriggers: true,
			SuperUser:       s.GetSuperUser(),
		}
		tr := NewTableRestorer(entry, st, opt)

		conn, err := s.GetConnectionWithUser(ctx, s.nonSuperUser, s.nonSuperUserPassword)
		s.Require().NoError(err)
		err = tr.Execute(ctx, utils.NewPGConn(conn))
		s.Require().NoError(err)
	})

	s.Run("session_replication_role is replica", func() {
		ctx := context.Background()
		schemaName := "public"
		tableName := "orders"
		fileName := "test_table"
		copyStmt := "COPY orders (id, user_id, order_amount, raise_error) FROM stdin;"
		entry := &toc.Entry{
			Namespace: &schemaName,
			Tag:       &tableName,
			FileName:  &fileName,
			CopyStmt:  &copyStmt,
		}
		data := "5\t1\t100.50\tTest exception\n"
		buf := new(bytes.Buffer)
		gzData := gzip.NewWriter(buf)
		_, err := gzData.Write([]byte(data))
		s.Require().NoError(err)
		err = gzData.Flush()
		s.Require().NoError(err)
		err = gzData.Close()
		s.Require().NoError(err)
		objSrc := &readCloserMock{Buffer: buf}

		st := new(testutils.StorageMock)
		st.On("GetObject", ctx, mock.Anything).Return(objSrc, nil)
		opt := &pgrestore.DataSectionSettings{
			ExitOnError:                      true,
			UseSessionReplicationRoleReplica: true,
			SuperUser:                        s.GetSuperUser(),
		}
		tr := NewTableRestorer(entry, st, opt)

		conn, err := s.GetConnectionWithUser(ctx, s.nonSuperUser, s.nonSuperUserPassword)
		s.Require().NoError(err)
		err = tr.Execute(ctx, utils.NewPGConn(conn))
		s.Require().NoError(err)
	})
}

// failingReadCloser returns the first part of a dump and then fails, as a storage
// read that breaks in the middle of a table would.
type failingReadCloser struct {
	data []byte
	err  error
}

func (r *failingReadCloser) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func (r *failingReadCloser) Close() error {
	return nil
}

func gzipDump(s *restoresSuite, data string) []byte {
	buf := new(bytes.Buffer)
	gzData := gzip.NewWriter(buf)
	_, err := gzData.Write([]byte(data))
	s.Require().NoError(err)
	s.Require().NoError(gzData.Close())
	return buf.Bytes()
}

func (s *restoresSuite) Test_TableRestorer_storage_read_error_keeps_connection() {
	for _, batchSize := range []int64{0, 2} {
		s.Run(fmt.Sprintf("batch size %d", batchSize), func() {
			ctx := context.Background()
			schemaName := "public"
			tableName := "users"
			fileName := "test_table"
			copyStmt := "COPY users (id, name, email) FROM stdin;"
			entry := &toc.Entry{
				Namespace: &schemaName,
				Tag:       &tableName,
				FileName:  &fileName,
				CopyStmt:  &copyStmt,
			}
			opt := &pgrestore.DataSectionSettings{
				ExitOnError: false,
				BatchSize:   batchSize,
			}
			idBase := 100 + batchSize*10

			// Three rows are readable, then the storage fails before the rest.
			buf := new(bytes.Buffer)
			gzData := gzip.NewWriter(buf)
			for i := int64(0); i < 5; i++ {
				if i == 3 {
					s.Require().NoError(gzData.Flush())
				}
				_, err := fmt.Fprintf(gzData, "%d\tbroken%d\tbroken%d_%d@example.com\n", idBase+i, i, batchSize, i)
				s.Require().NoError(err)
			}
			readable := buf.Len()
			s.Require().NoError(gzData.Close())
			brokenSrc := &failingReadCloser{
				data: buf.Bytes()[:readable],
				err:  errors.New("storage read failed"),
			}
			brokenSt := new(testutils.StorageMock)
			brokenSt.On("GetObject", ctx, mock.Anything).Return(brokenSrc, nil)

			goodSrc := &readCloserMock{Buffer: bytes.NewBuffer(gzipDump(s,
				fmt.Sprintf("%d\tgood\tgood%d@example.com\n", idBase+9, batchSize),
			))}
			goodSt := new(testutils.StorageMock)
			goodSt.On("GetObject", ctx, mock.Anything).Return(goodSrc, nil)

			conn, err := s.GetConnection(ctx)
			s.Require().NoError(err)
			defer func() { s.NoError(conn.Close(ctx)) }()
			pgConn := utils.NewPGConn(conn)

			// The table whose dump cannot be read fails, and the error is ignored.
			err = NewTableRestorer(entry, brokenSt, opt).Execute(ctx, pgConn)
			var ignored *IgnoredError
			s.Require().ErrorAs(err, &ignored)
			s.Require().ErrorContains(err, "storage read failed")

			// The next table on the same connection is restored.
			err = NewTableRestorer(entry, goodSt, opt).Execute(ctx, pgConn)
			s.Require().NoError(err)

			// The rows of the failed table were rolled back.
			var broken int
			err = conn.QueryRow(ctx, "SELECT count(*) FROM users WHERE name LIKE 'broken%'").Scan(&broken)
			s.Require().NoError(err)
			s.Equal(0, broken)
		})
	}
}
