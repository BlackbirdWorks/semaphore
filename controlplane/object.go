package controlplane

import "fmt"

// ValidateObject decodes and validates the bytes of one object by its kind. For a flag-set document it returns
// the decoded document; the documents are validated together by the caller. The errors are the ones of the
// controlplane package.
func ValidateObject(entry *ManifestObject, body []byte) (DecodeInfo, *FlagSetDocument, error) {
	switch entry.Kind {
	case KindFlags:
		if entry.Format == FormatTOML {
			// The format package does not read TOML; the relay does. Only the Check hook can look inside.
			return DecodeInfo{}, nil, nil
		}

		flags, info, err := UnmarshalFlags(body, entry.Format)
		if err != nil {
			return info, nil, fmt.Errorf("decode flags: %w", err)
		}

		err = ValidateFlags(flags)
		if err != nil {
			return info, nil, fmt.Errorf("validate flags: %w", err)
		}

		return info, nil, nil
	case KindFlagSets:
		doc, info, err := UnmarshalFlagSet(body)
		if err != nil {
			return info, nil, fmt.Errorf("decode flag sets: %w", err)
		}

		return info, doc, nil
	case KindSegments:
		doc, info, err := UnmarshalSegments(body)
		if err != nil {
			return info, nil, fmt.Errorf("decode segments: %w", err)
		}

		err = ValidateSegments(doc)
		if err != nil {
			return info, nil, fmt.Errorf("validate segments: %w", err)
		}

		return info, nil, nil
	}

	return DecodeInfo{}, nil, fmt.Errorf("%w: kind %q", ErrInvalid, entry.Kind)
}
