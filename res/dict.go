// Package res defines shared node topics and translation resources.
package res

import (
	"github.com/BurntSushi/toml"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
)

// Dictionary holds localized messages.
type Dictionary struct {
	bundle *i18n.Bundle
}

// NewDictionary loads cn.toml with English as the default language.
func NewDictionary() *Dictionary {
	bundle := i18n.NewBundle(language.English)
	bundle.RegisterUnmarshalFunc("toml", toml.Unmarshal)
	bundle.LoadMessageFile("cn.toml")

	return &Dictionary{bundle: bundle}
}

// Load is reserved for explicit resource loading and currently does nothing.
func (d *Dictionary) Load() {
}
