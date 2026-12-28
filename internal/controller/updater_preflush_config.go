package controller

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The my.cnf option names of the three settings a planned pre-flush
// changes, as normalizedMySQLSettings spells them.
const (
	optMaxDirtyPagesPct    = "innodb-max-dirty-pages-pct"
	optMaxDirtyPagesPctLwm = "innodb-max-dirty-pages-pct-lwm"
	optIOCapacity          = "innodb-io-capacity"

	// maxDirtyPagesPctValue is the largest innodb_max_dirty_pages_pct and
	// innodb_max_dirty_pages_pct_lwm MySQL accepts; both start at 0.
	maxDirtyPagesPctValue = 99.999
	// minIOCapacityValue is the smallest innodb_io_capacity MySQL accepts.
	minIOCapacityValue = 100
)

// configuredDirtyPageSettings returns the dirty-page settings site's my.cnf
// configures: what a planned pre-flush restores before the site's pod is
// replaced. An option the my.cnf does not set is nil, and is restored to
// the server's compiled-in default (SET GLOBAL ... = DEFAULT), which is
// what an unconfigured my.cnf gives mysqld; the defaults differ between
// MySQL versions (innodb_io_capacity is 200 on 8.x, 10000 on 9.x), so none
// is assumed here. It reads the spec, never the live server, because an operator
// that stopped in the middle of a pre-flush may have left the live values
// at 0.
//
// The settings are merged as generateMyCnf merges them: the group's
// spec.mysqlConf, then the site's, key by key, after
// normalizedMySQLSettings (hyphens, aliases, unsafe values dropped). None
// of the three is in the base settings, the owned settings or the PITR
// refusals. For each option both the plain name and its loose- spelling
// count; generateMyCnf sorts its lines and MySQL honours the last
// occurrence, so the key that sorts later (loose-) wins when both are set.
// maximum- caps a value and does not set one, so it is ignored. A value
// that does not parse, or that MySQL would not take as it is (a percentage
// that is not finite or outside 0 to 99.999, an innodb_io_capacity under
// 100), is an error, and the pre-flush is then skipped before it changes
// anything, because the operator never sets a value it cannot restore.
func configuredDirtyPageSettings(fg *v1beta1.MysqlFailoverGroup, site string) (mysql.DirtyPageRestore, error) {
	settings := normalizedMySQLSettings(fg.Spec.MysqlConf)
	found := false
	for _, s := range fg.Spec.Sites {
		if s.Name == site {
			for k, v := range normalizedMySQLSettings(s.MysqlConf) {
				settings[k] = v
			}
			found = true
			break
		}
	}
	if !found {
		return mysql.DirtyPageRestore{}, fmt.Errorf("site %q is not in the group's spec", site)
	}
	var out mysql.DirtyPageRestore
	for _, f := range []struct {
		opt   string
		float **float64
		uint  **uint64
	}{
		{opt: optMaxDirtyPagesPct, float: &out.MaxDirtyPagesPct},
		{opt: optMaxDirtyPagesPctLwm, float: &out.MaxDirtyPagesPctLwm},
		{opt: optIOCapacity, uint: &out.IOCapacity},
	} {
		key, raw, ok := effectiveMySQLOption(settings, f.opt)
		if !ok {
			continue
		}
		v := strings.TrimSpace(raw)
		if f.float != nil {
			n, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return mysql.DirtyPageRestore{}, fmt.Errorf("spec.mysqlConf %s=%q is not a number", key, raw)
			}
			// ParseFloat takes NaN and Inf, which would render as SQL
			// that is not a numeric literal.
			if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || n > maxDirtyPagesPctValue {
				return mysql.DirtyPageRestore{}, fmt.Errorf("spec.mysqlConf %s=%q is not a percentage from 0 to %s", key, raw,
					strconv.FormatFloat(maxDirtyPagesPctValue, 'f', -1, 64))
			}
			*f.float = &n
			continue
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return mysql.DirtyPageRestore{}, fmt.Errorf("spec.mysqlConf %s=%q is not a whole number", key, raw)
		}
		if n < minIOCapacityValue {
			return mysql.DirtyPageRestore{}, fmt.Errorf("spec.mysqlConf %s=%q is under MySQL's minimum of %d", key, raw, minIOCapacityValue)
		}
		*f.uint = &n
	}
	return out, nil
}

// effectiveMySQLOption returns the key and value MySQL applies for opt from
// the merged settings: the last of <opt> and loose-<opt> in the rendered
// my.cnf, whose lines are sorted. That is the loose one for the innodb
// options, and the plain one for an option after "l".
func effectiveMySQLOption(settings map[string]string, opt string) (string, string, bool) {
	first, last := opt, "loose-"+opt
	if first > last {
		first, last = last, first
	}
	for _, key := range []string{last, first} {
		if v, ok := settings[key]; ok {
			return key, v, true
		}
	}
	return "", "", false
}
