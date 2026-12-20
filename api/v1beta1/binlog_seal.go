package v1beta1

import (
	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ValidBinlogSealRequestID checks the sortable, canonical request ID format.
func ValidBinlogSealRequestID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == s
}

// BinlogSealStatus holds the latest request and the shared rotation throttle.
type BinlogSealStatus struct {
	// LastAttemptAt throttles attempts across operator restarts.
	// +optional
	LastAttemptAt *metav1.Time `json:"lastAttemptAt,omitempty"`
	// Request is retained after removing the annotation or disabling PITR.
	// +optional
	Request *BinlogSealRequestStatus `json:"request,omitempty"`
}

// BinlogSealRequestStatus is the durable receipt for one requested seal.
type BinlogSealRequestStatus struct {
	// +kubebuilder:validation:MaxLength=36
	ID string `json:"id"`
	// +kubebuilder:validation:Enum=Pending;Rotating;AwaitingArchive;Succeeded;Failed
	Phase     string      `json:"phase"`
	StartedAt metav1.Time `json:"startedAt"`
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Site string `json:"site,omitempty"`
	// +optional
	TopologyGeneration int64 `json:"topologyGeneration,omitempty"`
	// FailoverSequence also detects promotions that retain the same active site.
	// +optional
	FailoverSequence int64 `json:"failoverSequence,omitempty"`
	// +optional
	Generation int64 `json:"generation,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ServerUUID string `json:"serverUUID,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=4096
	Destination string `json:"destination,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ArchiveID string `json:"archiveID,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=253
	KeyRevision string `json:"keyRevision,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=255
	File string `json:"file,omitempty"`
	// FileToken associates the sealed file with the earlier active-file observation.
	// +optional
	// +kubebuilder:validation:MaxLength=128
	FileToken string `json:"fileToken,omitempty"`
	// ContentID is the verified archive object's content identity.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ContentID string `json:"contentID,omitempty"`
	// LastEventTime is the file's last event timestamp. It does not certify a restore target.
	// +optional
	LastEventTime *metav1.Time `json:"lastEventTime,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=256
	Message string `json:"message,omitempty"`
}
