\set from   (random(1, 1000))
\set to     (random(1, 1000))
\set amount (random(1, 100))

DO $$
BEGIN
  LET bal = (SELECT balance FROM wallet WHERE user_id = :from);
  IF bal >= :amount THEN
    UPDATE wallet SET balance = balance - :amount WHERE user_id = :from;
    UPDATE wallet SET balance = balance + :amount WHERE user_id = :to;
  END IF;
END $$
