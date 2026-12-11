# Note for LLM agents

This crate selects libcurl for the build and links OpenSSL. Two documents
describe the rules. Read them before you change `src/lib.rs` or
`src/libcurl.rs`:

- `doc/dev/deps/curl.md`: how the build selects libcurl (the bundled one or
  the system one) and how it links the system libcurl.
- `doc/dev/deps/openssl.md`: the principles of the project about OpenSSL.

Rules:

- The documents describe the behavior that the project wants. If the code
  and a document disagree, show this to the author. Do not change the code
  only to make it agree with the document.
- If you change the selection of libcurl or the use of OpenSSL, change the
  documents in the same commit.
