package controller

import (
	"strconv"
	"strings"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// preflushConfigGroup is a two-site group with the given group-level and
// dc2 mysqlConf.
func preflushConfigGroup(group, dc2 map[string]v1beta1.MysqlConfValue) *v1beta1.MysqlFailoverGroup {
	return &v1beta1.MysqlFailoverGroup{Spec: v1beta1.MysqlFailoverGroupSpec{
		MysqlConf: group,
		Sites:     []v1beta1.SiteSpec{{Name: "dc1"}, {Name: "dc2", MysqlConf: dc2}},
	}}
}

func TestConfiguredDirtyPageSettings(t *testing.T) {
	type conf = map[string]v1beta1.MysqlConfValue
	// want is pct/lwm/io_capacity, DEFAULT where the server's compiled-in
	// default is restored.
	for _, tc := range []struct {
		name       string
		group, dc2 conf
		site       string
		want       string
	}{
		{name: "none set", site: "dc2", want: "DEFAULT/DEFAULT/DEFAULT"},
		{name: "underscore spelling", site: "dc1", group: conf{"innodb_max_dirty_pages_pct": "75"}, want: "75/DEFAULT/DEFAULT"},
		{name: "hyphen spelling", site: "dc1", group: conf{"innodb-max-dirty-pages-pct": "75", "innodb-max-dirty-pages-pct-lwm": "5", "innodb-io-capacity": "300"},
			want: "75/5/300"},
		{name: "loose spelling", site: "dc1", group: conf{"loose_innodb_max_dirty_pages_pct": "60", "loose-innodb_io_capacity": "400"},
			want: "60/DEFAULT/400"},
		{name: "a fractional percentage", site: "dc1", group: conf{"innodb_max_dirty_pages_pct": " 75.5 "}, want: "75.5/DEFAULT/DEFAULT"},
		{name: "the site overrides the group", site: "dc2",
			group: conf{"innodb_max_dirty_pages_pct": "75", "innodb_io_capacity": "300"},
			dc2:   conf{"innodb-max-dirty-pages-pct": "50"},
			want:  "50/DEFAULT/300"},
		{name: "another site's override does not apply", site: "dc1",
			group: conf{"innodb_max_dirty_pages_pct": "75"},
			dc2:   conf{"innodb-max-dirty-pages-pct": "50"},
			want:  "75/DEFAULT/DEFAULT"},
		{name: "loose wins over plain", site: "dc1",
			group: conf{"innodb_max_dirty_pages_pct": "75", "loose-innodb-max-dirty-pages-pct": "40"},
			want:  "40/DEFAULT/DEFAULT"},
		{name: "loose in the group wins over plain in the site", site: "dc2",
			group: conf{"loose-innodb-io-capacity": "800"},
			dc2:   conf{"innodb_io_capacity": "300"},
			want:  "DEFAULT/DEFAULT/800"},
		{name: "the bounds MySQL takes", site: "dc1",
			group: conf{"innodb_max_dirty_pages_pct": "99.999", "innodb_max_dirty_pages_pct_lwm": "0", "innodb_io_capacity": "100"},
			want:  "99.999/0/100"},
		{name: "maximum- sets nothing", site: "dc1",
			group: conf{"maximum-innodb-max-dirty-pages-pct": "50", "maximum_innodb_io_capacity": "100"},
			want:  "DEFAULT/DEFAULT/DEFAULT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := configuredDirtyPageSettings(preflushConfigGroup(tc.group, tc.dc2), tc.site)
			if err != nil {
				t.Fatal(err)
			}
			if got.String() != tc.want {
				t.Fatalf("settings = %s, want %s", got, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		group map[string]v1beta1.MysqlConfValue
	}{
		{"pct not a number", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "high"}},
		{"lwm empty", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct_lwm": ""}},
		{"io capacity with a suffix", map[string]v1beta1.MysqlConfValue{"innodb_io_capacity": "2K"}},
		{"io capacity negative", map[string]v1beta1.MysqlConfValue{"innodb_io_capacity": "-1"}},
		// ParseFloat accepts these spellings; they would render as SQL
		// that is not a numeric literal.
		{"pct NaN", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "NaN"}},
		{"pct Inf", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "Inf"}},
		{"lwm -Infinity", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct_lwm": "-Infinity"}},
		{"lwm +inf", map[string]v1beta1.MysqlConfValue{"loose-innodb_max_dirty_pages_pct_lwm": "+inf"}},
		// Outside the range MySQL takes.
		{"pct negative", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "-1"}},
		{"pct 100", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "100"}},
		{"lwm above 99.999", map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct_lwm": "99.9995"}},
		{"io capacity under 100", map[string]v1beta1.MysqlConfValue{"innodb_io_capacity": "99"}},
		{"io capacity 0", map[string]v1beta1.MysqlConfValue{"innodb_io_capacity": "0"}},
	} {
		t.Run("unparsable: "+tc.name, func(t *testing.T) {
			if got, err := configuredDirtyPageSettings(preflushConfigGroup(tc.group, nil), "dc1"); err == nil {
				t.Fatalf("settings = %s, want an error", got)
			}
		})
	}
	t.Run("unknown site", func(t *testing.T) {
		if _, err := configuredDirtyPageSettings(preflushConfigGroup(nil, nil), "dc9"); err == nil {
			t.Fatal("no error for a site the spec does not have")
		}
	})
}

func fmtOptFloat(v *float64) string {
	if v == nil {
		return "DEFAULT"
	}
	return strconv.FormatFloat(*v, 'f', -1, 64)
}

func fmtOptUint(v *uint64) string {
	if v == nil {
		return "DEFAULT"
	}
	return strconv.FormatUint(*v, 10)
}

// lastMyCnfOptionValue returns the value of the last line of a rendered
// my.cnf that sets opt or loose-opt: the one MySQL applies.
func lastMyCnfOptionValue(cnf, opt string) (string, bool) {
	val, ok := "", false
	for _, line := range strings.Split(cnf, "\n") {
		for _, key := range []string{opt, "loose-" + opt} {
			if v, found := strings.CutPrefix(line, key+"="); found {
				val, ok = v, true
			}
		}
	}
	return val, ok
}

// TestConfiguredDirtyPageSettingsMatchesMyCnf keeps the restore target in
// step with the my.cnf the site actually starts with: for each mysqlConf
// combination, the value the last matching line of generateMyCnf sets is
// the value configuredDirtyPageSettings returns.
func TestConfiguredDirtyPageSettingsMatchesMyCnf(t *testing.T) {
	type conf = map[string]v1beta1.MysqlConfValue
	for _, tc := range []struct {
		name       string
		group, dc2 conf
	}{
		{name: "none"},
		{name: "group only", group: conf{"innodb_max_dirty_pages_pct": "75", "innodb_max_dirty_pages_pct_lwm": "5", "innodb_io_capacity": "300"}},
		{name: "site overrides", group: conf{"innodb_max_dirty_pages_pct": "75"}, dc2: conf{"innodb-max-dirty-pages-pct": "50", "innodb_io_capacity": "1000"}},
		{name: "loose and plain", group: conf{"innodb_max_dirty_pages_pct": "75", "loose_innodb_max_dirty_pages_pct": "40"}},
		{name: "loose in group, plain in site", group: conf{"loose-innodb-io-capacity": "800"}, dc2: conf{"innodb_io_capacity": "300"}},
		{name: "plain in group, loose in site", group: conf{"innodb-io-capacity": "800"}, dc2: conf{"loose_innodb_io_capacity": "300"}},
		{name: "maximum spelling", group: conf{"maximum-innodb-max-dirty-pages-pct": "50", "innodb_max_dirty_pages_pct_lwm": "2.5"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := preflushConfigGroup(tc.group, tc.dc2)
			for _, site := range fg.Spec.Sites {
				got, err := configuredDirtyPageSettings(fg, site.Name)
				if err != nil {
					t.Fatal(err)
				}
				cnf := generateMyCnf(fg, false, site)
				for _, c := range []struct {
					opt string
					got string
				}{
					{optMaxDirtyPagesPct, fmtOptFloat(got.MaxDirtyPagesPct)},
					{optMaxDirtyPagesPctLwm, fmtOptFloat(got.MaxDirtyPagesPctLwm)},
					{optIOCapacity, fmtOptUint(got.IOCapacity)},
				} {
					// No line: the server's default applies, which the
					// restore sets with DEFAULT.
					want, ok := lastMyCnfOptionValue(cnf, c.opt)
					if !ok {
						want = "DEFAULT"
					}
					if c.got != want {
						t.Errorf("site %s: %s = %s, but the rendered my.cnf applies %s:\n%s", site.Name, c.opt, c.got, want, cnf)
					}
				}
			}
		})
	}
}
