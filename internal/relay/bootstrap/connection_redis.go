package bootstrap

// RedisFlagFile is a virtual flag file of a redis connection: the keys under a prefix, one flag for each key (the
// layout of GO Feature Flag), read as one flag file.
type RedisFlagFile struct {
	// Key is the name a flag source reads the flag file by: a relative key that ends in .json, such as goff-flags.json.
	// It is no key of the server, and it stands in front of one of the same name.
	Key string `json:"key" validate:"required,cloudkeyjson" yaml:"key"`
	// Prefix is the prefix of the keys that hold one flag each: the flag is named by the key without the prefix. Empty
	// takes every key of the database.
	Prefix string `json:"prefix,omitempty" validate:"cloudprefix" yaml:"prefix,omitempty"`
}
