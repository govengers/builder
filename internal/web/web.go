// Package web serves the UI embedded in the binary (DEP-001, design B43): the built files, and
// index.html for every other path, so a deep link opens the app. `just ui-build` writes the build
// into html/dist; without it the committed placeholder html/index.html is served, so the embed
// compiles and the API works before the UI was ever built (LAY-005).
package web

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed all:html
var files embed.FS

// assets is the directory of Vite's content-hashed files: a name there never changes content.
const assets = "assets/"

// contentSecurityPolicy allows the UI exactly what it loads: its own scripts, styles, images and
// connections (REST and the sockets, same origin), no plugin, no base or form elsewhere, and no
// framing by any page. Styles the UI sets at run time go through the CSSOM, which style-src does
// not restrict.
const contentSecurityPolicy = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; " +
	"connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"

// Handler serves the embedded UI: the build when there is one, else the placeholder.
func Handler() (http.Handler, error) {
	root, err := fs.Sub(files, "html")
	if err != nil {
		return nil, err
	}
	if built, err := fs.Sub(root, "dist"); err == nil && exists(built, "index.html") {
		root = built
	}
	return handler(root), nil
}

// handler serves root: a file as it is, a missing asset as 404 (a chunk of an older build must
// fail, not load index.html as script), anything else as index.html for the router.
func handler(root fs.FS) http.Handler {
	fileServer := http.FileServerFS(root)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		name := strings.TrimPrefix(path.Clean("/"+request.URL.Path), "/")
		switch {
		case strings.HasPrefix(name, assets) && exists(root, name):
			writer.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		case strings.HasPrefix(name, assets):
			secure(writer.Header())
			http.NotFound(writer, request)
			return
		case name == "" || name == "index.html" || !exists(root, name):
			// index.html names the current build's assets: revalidated after every deploy
			writer.Header().Set("Cache-Control", "no-cache")
			request = request.Clone(request.Context())
			request.URL.Path = "/"
		default:
			writer.Header().Set("Cache-Control", "public, max-age=3600")
		}
		secure(writer.Header())
		fileServer.ServeHTTP(writer, request)
	})
}

// secure sets the headers of every UI response: the content security policy, no framing, no
// type sniffing, no referrer to another site.
func secure(header http.Header) {
	header.Set("Content-Security-Policy", contentSecurityPolicy)
	header.Set("X-Frame-Options", "DENY")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Referrer-Policy", "same-origin")
}

// exists reports whether name is a file of root; a directory, the root included, is not.
func exists(root fs.FS, name string) bool {
	info, err := fs.Stat(root, name)
	return err == nil && !info.IsDir()
}
