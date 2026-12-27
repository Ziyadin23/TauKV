package server

import (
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
	passOK := subtle.ConstantTimeCompare(pass, []byte(s.cfg.Password))
	if (userOK & passOK) == 1 {
		w.SimpleString("OK")
		return true
	}
	w.Error(errWrongPass)
	return false
}
