package storetest

// The names of the cases that the backends of the stores waive for a reason of their own: a test of a backend names
// them in the cases it leaves out.
const (
	// CaseVersionID is the case that reads an older version of an object.
	CaseVersionID = "version-id-reads-an-older-version"
	// CaseKeyRefusal is the case that a key that is not a clean relative path is refused.
	CaseKeyRefusal = "unclean-keys-are-refused"
	// CaseBodyCancel is the case that cancels a Get while it reads the body.
	CaseBodyCancel = "cancel-while-reading-the-body"
)
