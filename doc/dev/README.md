# Development Docs Index

This page is an entry point for documents in `doc/dev`.

## Processes and Maintenance

- [How do we triage incoming issues?](./triage.md)
- [Maintainer of the Week](./maintainer_of_the_week.md)
- [How we deal with flaky tests](./flaky.md)
- [Fuzzing SQL with SQLancer](./sqlancer.md)

## Infrastructure and Operations

- [Инструкция по смене адресов погашенного кластера](./change_iproto_advertise.md)
- [Инструкция по смене `pg_advertise` адреса](./change_pgproto_advertise.md)

## Schema and Upgrades

- [How to add schema changes to the catalog upgrade flow](./catalog_upgrade_guide.md)

## Build and Performance

- [Sccache in Picodata](./sccache.md)
- [Selection of libcurl](./deps/curl.md) and [principles about OpenSSL](./deps/openssl.md)

## SQL Internals and Design

- [AST-to-IR Plan: NamedWindows transformation](./named-windows-ast-transform.md)
- [Type System Release Notes](./type-system-release-notes.md)
- [How to generate SQL EBNF railroad diagrams](./sql_ebnf_railroad_diagrams.md)
