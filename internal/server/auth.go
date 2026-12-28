package server

import (
	"crypto/sha256"
	"crypto/subtle"

	"github.com/Ziyadin23/TauKV/internal/resp"
)

const (
	errNoAuth         = "NOAUTH Authentication required."
	errWrongPass      = "WRONGPASS invalid username-password pair or user is disabled."
	errNoPassConfig   = "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?"
	errAuthWrongArity = "ERR wrong number of arguments for 'auth' command"
)

var defaultUsername = []byte("default")

// Limits on the commands of a client that has not authenticated, as in Redis,
// so that it cannot make the server buffer much.
const (
	unauthMaxArgs = 10
	unauthMaxBulk = 16 << 10
)

func cmdAuth(s *Server, w *resp.Writer, args [][]byte) {
	s.authenticate(w, args)
}

// authenticate validates an AUTH command and writes the RESP reply. It reports
// whether authentication succeeded.
func (s *Server) authenticate(w *resp.Writer, args [][]byte) bool {
	if len(args) < 2 || len(args) > 3 {
		w.Error(errAuthWrongArity)
		return false
	}
	if s.cfg.Password == "" {
		w.Error(errNoPassConfig)
		return false
	}
	var userOK int
	var pass []byte
	if len(args) == 2 {
		userOK = 1
		pass = args[1]
	} else {
		userOK = subtle.ConstantTimeCompare(args[1], defaultUsername)
		pass = args[2]
	}
	// Comparing digests hides the length of the password as well.
	got := sha256.Sum256(pass)
	passOK := subtle.ConstantTimeCompare(got[:], s.passwordSum[:])
	if (userOK & passOK) == 1 {
		w.SimpleString("OK")
		return true
	}
	w.Error(errWrongPass)
	return false
}
