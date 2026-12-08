-- TEST-MATRIX: pgproto-2rsX1, iproto-2rsX1

-- TEST: motion-pk-hash-setup
-- SQL:
DROP TABLE IF EXISTS mh_dec;
DROP TABLE IF EXISTS mh_int;
CREATE TABLE mh_dec (a DECIMAL PRIMARY KEY, b INT);
CREATE TABLE mh_int (a INT PRIMARY KEY, b INT);
INSERT INTO mh_dec VALUES (1.0, 1), (1.00, 1);
INSERT INTO mh_int VALUES (1, 1);

-- TEST: motion-pk-hash-equal-keys-in-two-buckets
-- SQL:
SELECT bucket_id FROM mh_dec ORDER BY 1;
-- EXPECTED:
712, 2158

-- TEST: motion-pk-hash-equal-keys-are-not-temp-table-key
-- SQL:
SELECT count(*) FROM mh_int JOIN mh_dec ON mh_int.b = mh_dec.b;
-- EXPECTED:
2
