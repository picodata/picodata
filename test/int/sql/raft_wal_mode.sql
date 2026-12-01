-- TEST-MATRIX: iproto-2rsX1
--
-- The iproto runner connects as admin and runs on the raft leader; the
-- pgproto runner is denied the write into _pico_db_config (no
-- authentication), and ALTER SYSTEM SET requires a superuser by design:
-- the row it writes is an internal space and the initiator of the write
-- is the calling user.

-- TEST: default_is_write
-- SQL:
SELECT value FROM _pico_db_config WHERE key = 'raft_wal_mode';
-- EXPECTED:
'write'

-- TEST: invalid_value
-- SQL:
ALTER SYSTEM SET raft_wal_mode = 'bogus';
-- ERROR:
invalid value for 'raft_wal_mode': expected 'write' or 'sync', got bogus

-- TEST: invalid_type
-- SQL:
ALTER SYSTEM SET raft_wal_mode = true;
-- ERROR:
invalid value for 'raft_wal_mode': expected string, got boolean

-- TEST: set_sync
-- SQL:
ALTER SYSTEM SET raft_wal_mode = 'sync';

-- TEST: read_back_sync
-- SQL:
SELECT value FROM _pico_db_config WHERE key = 'raft_wal_mode';
-- EXPECTED:
'sync'

-- TEST: reset
-- SQL:
ALTER SYSTEM RESET raft_wal_mode;

-- TEST: read_after_reset
-- SQL:
SELECT value FROM _pico_db_config WHERE key = 'raft_wal_mode';
-- EXPECTED:
'write'
