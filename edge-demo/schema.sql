CREATE TABLE IF NOT EXISTS demo_transactions (
  row_id INTEGER PRIMARY KEY,
  tx_id TEXT NOT NULL,
  day INTEGER NOT NULL CHECK (day BETWEEN 1 AND 30),
  currency TEXT NOT NULL CHECK (currency IN ('USD','EUR')),
  time TEXT NOT NULL,
  channel TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  pending INTEGER NOT NULL CHECK (pending IN (0,1))
);
CREATE INDEX IF NOT EXISTS demo_transactions_currency_day
  ON demo_transactions(currency,day);
CREATE TABLE IF NOT EXISTS demo_session_actions (
  session_id TEXT NOT NULL,
  currency TEXT NOT NULL CHECK (currency IN ('USD','EUR')),
  tx_id TEXT NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('late','posted')),
  PRIMARY KEY(session_id,currency,tx_id,action)
);
CREATE INDEX IF NOT EXISTS demo_session_actions_session
  ON demo_session_actions(session_id,currency);
