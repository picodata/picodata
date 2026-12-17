## feat/auth

- When a client certificate is presented in pgproto, require the user from the
  startup packet to match certificate Common Name -- truncated at the first
  `@`. The check runs after the auth exchange, so a mismatch is
  indistinguishable from a bad password. It applies to every auth method, which
  is what turns a password login into a second factor. Also adds support for
  the `cert` auth method, which allows a user to disable password login in
  favor of certificate auth only ([!3688]).
