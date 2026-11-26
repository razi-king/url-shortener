// Package web embeds the page.
package web

import "embed"

//go:embed index.html
var Files embed.FS
