package restorers

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"testing"
	"testing/iotest"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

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

func (s *restoresSuite) Test_TableRestorer_readErrorKeepsConnectionUsable() {
	for _, batchSize := range []int64{0, 1} {
		s.Run(fmt.Sprintf("batch_size_%d", batchSize), func() {
			ctx := context.Background()
			conn, err := s.GetConnection(ctx)
			s.Require().NoError(err)
			defer conn.Close(ctx)

			_, err = conn.Exec(ctx, "CREATE TEMP TABLE bad (id int); CREATE TEMP TABLE good (id int)")
			s.Require().NoError(err)

			restore := func(table string, truncate bool) error {
				var buf bytes.Buffer
				gz := gzip.NewWriter(&buf)
				_, err := gz.Write([]byte("1\n"))
				s.Require().NoError(err)
				s.Require().NoError(gz.Flush())
				s.Require().NoError(gz.Close())
				if truncate {
					// Leave a complete row but cut off the gzip trailer.
					buf.Truncate(buf.Len() - 1)
				}

				st := new(testutils.StorageMock)
				st.On("GetObject", ctx, table).Return(&readCloserMock{Buffer: &buf}, nil)
				schema := "pg_temp"
				stmt := "COPY " + table + " FROM stdin"
				entry := &toc.Entry{Namespace: &schema, Tag: &table, FileName: &table, CopyStmt: &stmt}
				opt := &pgrestore.DataSectionSettings{BatchSize: batchSize}
				return NewTableRestorer(entry, st, opt).Execute(ctx, utils.NewPGConn(conn))
			}

			err = restore("bad", true)
			var ignored *IgnoredError
			s.Require().ErrorAs(err, &ignored)
			s.Require().ErrorIs(err, io.ErrUnexpectedEOF)
			s.Require().NoError(restore("good", false))

			var bad, good int
			err = conn.QueryRow(ctx, "SELECT (SELECT count(*) FROM bad), (SELECT count(*) FROM good)").Scan(&bad, &good)
			s.Require().NoError(err)
			s.Equal(0, bad)
			s.Equal(1, good)
		})
	}
}

func TestAbortCopyOnReadErrorPreservesBothErrors(t *testing.T) {
	t.Run("send CopyFail", func(t *testing.T) {
		r, w := io.Pipe()
		require.NoError(t, r.Close())
		f := pgproto3.NewFrontend(r, w)
		err := abortCopyOnReadError(t.Context(), f, io.ErrUnexpectedEOF)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.ErrorIs(t, err, io.ErrClosedPipe)
	})

	t.Run("receive ReadyForQuery", func(t *testing.T) {
		f := pgproto3.NewFrontend(iotest.ErrReader(io.ErrClosedPipe), io.Discard)
		err := abortCopyOnReadError(t.Context(), f, io.ErrUnexpectedEOF)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.ErrorIs(t, err, io.ErrClosedPipe)
	})
}
