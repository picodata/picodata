\set from   (random(1, 1000))
\set to     (random(1, 1000))
\set amount (random(1, 100))

SELECT balance FROM wallet WHERE user_id = :from;
UPDATE wallet SET balance = balance - :amount WHERE user_id = :from;
UPDATE wallet SET balance = balance + :amount WHERE user_id = :to;
