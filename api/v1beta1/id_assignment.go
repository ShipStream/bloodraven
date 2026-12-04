package v1beta1

// IDAssignment is spec.idAssignment: who chooses the user, group and
// fsGroup IDs of the pods the operator creates for a group.
type IDAssignment string

const (
	// IDAssignmentOperator keeps the IDs the operator fills in (the
	// default).
	IDAssignmentOperator IDAssignment = "Operator"
	// IDAssignmentPlatform leaves every ID the user did not set to the
	// platform (OpenShift's restricted-v2 SCC).
	IDAssignmentPlatform IDAssignment = "Platform"
)

// PlatformAssignsIDs reports whether spec.idAssignment is Platform.
func (s *MysqlFailoverGroupSpec) PlatformAssignsIDs() bool {
	return s.IDAssignment == IDAssignmentPlatform
}
