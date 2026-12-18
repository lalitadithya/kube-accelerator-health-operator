package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"runtime/debug"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// openFile opens a database in a new temporary folder, and returns it with its path. It closes the database at the
// end of the spec, unless the spec closed it.
func openFile(ctx context.Context) (*Driver, string) {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "incidentreports.db")
	d, err := Open(ctx, path)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	return d, path
}

// pragma returns the value of a pragma on a connection of db.
func pragma(ctx context.Context, db *sql.DB, name string) string {
	GinkgoHelper()

	var result string
	Expect(db.QueryRowContext(ctx, "PRAGMA "+name).Scan(&result)).To(Succeed())

	return result
}

// write writes value at key and fails the spec on an error.
func write(ctx context.Context, d *Driver, key string, value []byte, expected int64) int64 {
	GinkgoHelper()

	revision, err := d.Write(ctx, key, value, expected)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

var _ = Describe("The SQLite driver", func() {
	It("keeps the entries and the revision of a file across a reopen: a revision never goes back",
		func(ctx SpecContext) {
			d, path := openFile(ctx)
			created := write(ctx, d, "/reports/a", []byte("a"), 0)
			last := write(ctx, d, "/reports/b", []byte("b"), 0)
			Expect(d.Close()).To(Succeed())

			reopened, err := Open(ctx, path)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(reopened.Close)

			current, err := reopened.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(current).To(Equal(last))

			entry, _, err := reopened.Get(ctx, "/reports/a")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(Equal(&mvcc.Entry{Key: "/reports/a", Value: []byte("a"), ModRevision: created,
				CreateRevision: created}))

			// A read at a revision of the old process works.
			at, err := reopened.Range(ctx, mvcc.RangeRequest{Start: "/reports/", End: "/reports0", Revision: created})
			Expect(err).NotTo(HaveOccurred())
			Expect(at.Entries).To(HaveExactElements(HaveField("Key", "/reports/a")))

			Expect(write(ctx, reopened, "/reports/c", []byte("c"), 0)).To(Equal(last + 1))
		})

	It("creates only: an update and a delete fail with a clear error, and change nothing", func(ctx SpecContext) {
		d, _ := openFile(ctx)
		created := write(ctx, d, "/reports/a", []byte("a"), 0)

		for _, value := range [][]byte{[]byte("b"), nil} {
			_, err := d.Write(ctx, "/reports/a", value, created)
			Expect(err).To(MatchError(ContainSubstring("the SQLite driver is create-only")))
		}

		current, err := d.Revision(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(current).To(Equal(created))

		entry, _, err := d.Get(ctx, "/reports/a")
		Expect(err).NotTo(HaveOccurred())
		Expect(entry).To(Equal(&mvcc.Entry{Key: "/reports/a", Value: []byte("a"), ModRevision: created,
			CreateRevision: created}))
	})

	It("writes a file in the WAL mode, with a busy timeout and the temporary data in memory, and reads it with "+
		"connections that cannot write", func(ctx SpecContext) {
		d, _ := openFile(ctx)

		Expect(pragma(ctx, d.writer, "journal_mode")).To(Equal("wal"))
		Expect(pragma(ctx, d.reader, "journal_mode")).To(Equal("wal"))
		Expect(pragma(ctx, d.writer, "synchronous")).To(Equal("1"))
		Expect(pragma(ctx, d.writer, "journal_size_limit")).To(Equal("67108864"))

		for _, db := range []*sql.DB{d.writer, d.reader} {
			Expect(pragma(ctx, db, "busy_timeout")).To(Equal("10000"))
			Expect(pragma(ctx, db, "temp_store")).To(Equal("2"))
		}

		Expect(pragma(ctx, d.writer, "query_only")).To(Equal("0"))
		Expect(pragma(ctx, d.reader, "query_only")).To(Equal("1"))

		_, err := d.reader.ExecContext(ctx, `UPDATE meta SET value = value + 1 WHERE name = 'revision'`)
		Expect(err).To(HaveOccurred())
	})

	It("lets a write commit while a read transaction of a file is open", func(ctx SpecContext) {
		d, _ := openFile(ctx)
		before := write(ctx, d, "/reports/a", []byte("a"), 0)

		tx, err := d.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { rollback(tx) })

		current, err := revision(ctx, tx)
		Expect(err).NotTo(HaveOccurred())
		Expect(current).To(Equal(before))

		Expect(write(ctx, d, "/reports/b", []byte("b"), 0)).To(Equal(before + 1))

		// The read transaction keeps its snapshot.
		current, err = revision(ctx, tx)
		Expect(err).NotTo(HaveOccurred())
		Expect(current).To(Equal(before))
	})

	// modernc.org/sqlite needs the version of modernc.org/libc of its own go.mod (its doc.go). A raise of either
	// module by the module graph fails this spec, so that both move together.
	It("links modernc.org/libc at the version that modernc.org/sqlite needs", func() {
		info, ok := debug.ReadBuildInfo()
		Expect(ok).To(BeTrue())

		versions := map[string]string{}
		for _, dep := range info.Deps {
			versions[dep.Path] = dep.Version
		}

		libc := map[string]string{"v1.64.0": "v1.80.1"}
		Expect(libc).To(HaveKey(versions["modernc.org/sqlite"]), "add the libc of the new modernc.org/sqlite here")
		Expect(versions["modernc.org/libc"]).To(Equal(libc[versions["modernc.org/sqlite"]]))
	})
})
