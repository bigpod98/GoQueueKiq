package dashboard

import (
	"crypto/subtle"
	"net/http"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Browsers attach the application's session cookie, or a cached password, to
// forms that other sites submit. Changes therefore pass two checks. The
// origin check uses the headers browsers add to such requests. The form must
// also repeat a random cookie. The cookie alone is insufficient because a
// sibling domain can set an unprefixed cookie. Replicas need no shared secret.
const (
	formField   = "token"
	tokenLength = 64 // of kiq.NewToken
)

// The __Host- prefix keeps sibling domains from replacing the cookie, but
// browsers only accept it over HTTPS. Behind a proxy that terminates TLS the
// scheme is unknown, so the plain name is used there.
func cookieName(r *http.Request) string {
	if r.TLS != nil {
		return "__Host-kiq-dashboard"
	}
	return "kiq-dashboard"
}

func tokens(r *http.Request) []string {
	var found []string
	for _, cookie := range r.CookiesNamed(cookieName(r)) {
		if len(cookie.Value) == tokenLength {
			found = append(found, cookie.Value)
		}
	}
	return found
}

// addToken gives a page with forms the browser's token, issuing one if it has
// none. Lax rather than Strict keeps it when the page is opened through a link
// elsewhere, where a new token would invalidate the forms in other tabs.
func (p *page) addToken(w http.ResponseWriter, r *http.Request) {
	if p.Token != "" {
		return
	}
	if existing := tokens(r); len(existing) > 0 {
		p.Token = existing[0]
		return
	}
	p.Token = kiq.NewToken()
	http.SetCookie(w, &http.Cookie{
		Name: cookieName(r), Value: p.Token, Path: "/",
		Secure: r.TLS != nil, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	})
}

// validForm requires evidence that a browser submitted the form from this
// dashboard. CrossOriginProtection alone allows requests without either
// header and user-initiated navigations ("none"), neither of which we need.
func (h *handler) validForm(w http.ResponseWriter, r *http.Request) bool {
	site := r.Header.Get("Sec-Fetch-Site")
	if site == "none" || (site == "" && r.Header.Get("Origin") == "") {
		return false
	}
	if h.origin.Check(r) != nil {
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	if err := r.ParseForm(); err != nil || len(r.PostForm[formField]) != 1 {
		return false
	}
	submitted := r.PostForm.Get(formField)
	for _, token := range tokens(r) {
		if subtle.ConstantTimeCompare([]byte(token), []byte(submitted)) == 1 {
			return true
		}
	}
	return false
}
