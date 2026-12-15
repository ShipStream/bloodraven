package fakemysql

import "slices"

// SeedRestrictions records partial-revoke restrictions of the account
// 'username'@'host' directly: privileges withheld on each of databases, as
// User_attributes.Restrictions holds them after REVOKE ... ON db.* of a
// globally granted privilege. Like SeedTenant it issues no statement, writes
// no binlog entry and moves no counter. It is how the tests and benchmarks
// of the tenant verification snapshot (#400) load restriction arrays of
// thousands of entries, and rows a statement could not produce (a legacy
// escaped spelling, a folded spelling on another case), without measuring
// their creation. The account need not exist yet.
func (s *Server) SeedRestrictions(username, host string, privileges []string, databases ...string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	key := AccountKey(username, host)
	if s.Restrictions == nil {
		s.Restrictions = map[string]map[string][]string{}
	}
	for _, database := range databases {
		if s.Restrictions[database] == nil {
			s.Restrictions[database] = map[string][]string{}
		}
		held := s.Restrictions[database][key]
		for _, p := range privileges {
			if !slices.Contains(held, p) {
				held = append(held, p)
			}
		}
		s.Restrictions[database][key] = held
	}
}
