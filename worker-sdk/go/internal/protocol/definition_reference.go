package protocol

import "regexp"

var (
	definitionName = regexp.MustCompile(DefinitionNamePattern)
	versionSuffix  = regexp.MustCompile(DefinitionVersionSuffixPattern)
)

func ValidDefinitionReference(scope, name string, version int64) bool {
	return (scope == "tenant" || scope == "global") &&
		len(name) <= DefinitionNameMaxLength && definitionName.MatchString(name) && !versionSuffix.MatchString(name) &&
		version > 0
}
