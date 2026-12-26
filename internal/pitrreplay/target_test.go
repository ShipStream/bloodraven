package pitrreplay

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

// answers is a server that answers every query with the same rows, and then
// err.
type answers struct {
	rows [][]driver.Value
	err  error
	fail error // instead of the rows
}

func (a *answers) Connect(context.Context) (driver.Conn, error) { return a, nil }
func (a *answers) Driver() driver.Driver                        { return nil }
func (a *answers) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("not used") }
func (a *answers) Close() error                                 { return nil }
func (a *answers) Begin() (driver.Tx, error)                    { return nil, errors.New("not used") }
func (a *answers) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if a.fail != nil {
		return nil, a.fail
	}
	return &answerRows{a, 0}, nil
}

type answerRows struct {
	*answers
	next int
}

func (r *answerRows) Columns() []string { return []string{"a", "b", "c"} }
func (r *answerRows) Next(into []driver.Value) error {
	if r.next < len(r.rows) {
		copy(into, r.rows[r.next])
		r.next++
		return nil
	}
	if r.err != nil {
		return r.err
	}
	return io.EOF
}

func TestOtherEngines(t *testing.T) {
	broken := errors.New("broken")
	row := []driver.Value{"app", "flat", "MyISAM"}
	for name, c := range map[string]struct {
		server answers
		want   []tableEngine
		err    string
	}{
		"none":              {answers{}, nil, ""},
		"some":              {answers{rows: [][]driver.Value{row, {"app", "odd", ""}}}, []tableEngine{{"app", "flat", "MyISAM"}, {"app", "odd", ""}}, ""},
		"query fails":       {answers{fail: broken}, nil, "broken"},
		"fails in the rows": {answers{rows: [][]driver.Value{row}, err: broken}, nil, "broken"},
		"NULL":              {answers{rows: [][]driver.Value{{"app", "flat", nil}}}, nil, "converting NULL"},
	} {
		t.Run(name, func(t *testing.T) {
			db := sql.OpenDB(&c.server)
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			got, err := (&target{conn: conn}).otherEngines(context.Background())
			if (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) || !slices.Equal(got, c.want) {
				t.Fatalf("%v, %v; want %v, %q", got, err, c.want, c.err)
			}
		})
	}
}
