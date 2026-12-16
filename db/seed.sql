# Seed data for scenario 1 (normal dispatch): 3 accounts x 5 orders.
# Other scenarios (race / failure matrix / money-out guard / recovery / circuit)
# are reset on demand by `dispatcher --scenario N`.

INSERT INTO accounts (id, owner_id, name, account_no, balance, per_order_limit, daily_limit, daily_paid, range_min, range_max) VALUES
  (1, 101, 'wallet-a', 'ACC-1001', 50000.00, 0,     0,     0, 0, 0),
  (2, 102, 'wallet-b', 'ACC-1002', 20000.00, 15000, 0,     0, 0, 0),
  (3, 103, 'wallet-c', 'ACC-1003', 8000.00,  0,     10000, 0, 0, 0);

INSERT INTO orders (id, code, amount, payee_account, payee_name, bank_code, status) VALUES
  (1, 'PAY-20260101-0001', 12000.00, 'ACC-9001', 'Ann',   'BANK01', 0),
  (2, 'PAY-20260101-0002',  9500.50, 'ACC-9002', 'Bob',   'BANK02', 0),
  (3, 'PAY-20260101-0003',  5000.00, 'ACC-9003', 'Cathy', 'BANK01', 0),
  (4, 'PAY-20260101-0004',  5000.00, 'ACC-1001', 'SelfA', 'BANK01', 0),  -- self-transfer order of wallet-a; pairing must exclude it
  (5, 'PAY-20260101-0005',   990.25, 'ACC-9005', 'Dan',   'BANK03', 0);
