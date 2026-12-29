package locks

// MetadataRegistry implements L4 metadata optimistic version checks (title,
// custom metadata, etc.). It is stateless: callers pass the authoritative
// current revision (from DB/updated_at projection) and the expected revision.
type MetadataRegistry struct{}

// NewMetadataRegistry returns an L4 checker.
func NewMetadataRegistry() *MetadataRegistry { return &MetadataRegistry{} }

// CheckVersion is the generic optimistic version check shared by L3/L4 style
// gates.
//
// Rules:
//   - If currentValue already equals newValue, the change is idempotent:
//     alreadyApplied=true, nil error, regardless of expected/current version.
//   - If expected == current, the write may proceed: (false, nil).
//   - Otherwise a *VersionConflictError is returned with the current version
//     and value so the caller can map it to 409 / 42005.
func CheckVersion(expected, current int64, currentValue, newValue string) (alreadyApplied bool, err *VersionConflictError) {
	if currentValue == newValue {
		return true, nil
	}
	if expected == current {
		return false, nil
	}
	return false, &VersionConflictError{
		ExpectedVersion: expected,
		CurrentVersion:  current,
		CurrentValue:    currentValue,
		RequestedValue:  newValue,
	}
}

// CheckMetadataChange compares expectedRev against currentRev and returns a
// *MetadataConflictError when they differ (nil when equal).
func (r *MetadataRegistry) CheckMetadataChange(entityKind, entityID, field string, expectedRev, currentRev int64) *MetadataConflictError {
	if expectedRev == currentRev {
		return nil
	}
	return &MetadataConflictError{
		EntityKind:      entityKind,
		EntityID:        entityID,
		Field:           field,
		ExpectedVersion: expectedRev,
		CurrentVersion:  currentRev,
	}
}

// CheckMetadataChangeDetailed is the richer L4 check that also applies the
// "target value already equals current value" idempotent short-circuit and
// fills CurrentVersion/UpdatedBy/CurrentValue for the 42005 details payload.
func (r *MetadataRegistry) CheckMetadataChangeDetailed(entityKind, entityID, field string, expectedRev, currentRev int64, currentValue, newValue, updatedBy string) *MetadataConflictError {
	already, err := CheckVersion(expectedRev, currentRev, currentValue, newValue)
	if already || err == nil {
		return nil
	}
	err.EntityKind = entityKind
	err.EntityID = entityID
	err.Field = field
	err.UpdatedBy = updatedBy
	return err
}
