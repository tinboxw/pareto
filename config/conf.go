// Package config loads configuration trees and persists configuration publications.
package config

// DataType identifies the document encoding.
type DataType = string

// Document encodings. Store.Load accepts JSON and YAML.
const (
	Json    DataType = "json"
	Yaml    DataType = "yaml" // for both yaml and yml
	MsgPack DataType = "msgpack"
)

// FileType selects the configuration storage backend.
type FileType = string

// Storage backends supported by Store.Load.
const (
	Text   FileType = "text"
	Boltdb FileType = "boltdb"
)
