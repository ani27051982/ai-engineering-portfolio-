-- System accounts, one set per supported currency. Their ids are derived from code and currency
-- ('acc_' + the first 20 hex digits of sha256('<code>|<currency>')), the same function the service uses
-- (AccountIds.of), so the in-memory store and Postgres agree on every id.
--
-- Author: Animesh Kumar Dubey

INSERT INTO accounts (id, code, type, currency, system)
SELECT 'acc_' || left(encode(sha256(convert_to(s.code || '|' || c.currency, 'UTF8')), 'hex'), 20),
       s.code, s.type, c.currency, true
  FROM (VALUES ('cash:clearing', 'ASSET'),
               ('bank:settlement', 'ASSET'),
               ('revenue:fees', 'REVENUE'),
               ('auth:holds', 'LIABILITY'),
               ('auth:receivable', 'ASSET')) AS s (code, type)
 CROSS JOIN (VALUES ('USD'), ('EUR'), ('INR'), ('GBP')) AS c (currency);

INSERT INTO account_balances (account_id)
SELECT id FROM accounts WHERE system;
