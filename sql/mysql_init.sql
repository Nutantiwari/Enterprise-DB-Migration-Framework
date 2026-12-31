CREATE TABLE IF NOT EXISTS customers (
    customer_id INT PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    email VARCHAR(120) NOT NULL,
    is_active TINYINT(1) DEFAULT 1,
    balance DECIMAL(10, 2) DEFAULT 0.00,
    updated_at DATETIME NOT NULL
);

INSERT INTO customers (customer_id, full_name, email, is_active, balance, updated_at) VALUES
(1, 'Aarav Sharma', 'aarav@example.com', 1, 1500.50, '2026-12-01 10:00:00'),
(2, 'Priya Verma', 'priya@example.com', 1, 2400.00, '2026-12-02 11:30:00'),
(3, 'Rohan Gupta', 'rohan@example.com', 0, 500.25, '2026-12-03 09:15:00'),
(4, 'Neha Tiwari', 'neha@example.com', 1, 3200.75, '2026-12-04 14:20:00'),
(5, 'Kabir Singh', 'kabir@example.com', 1, 980.00, '2026-12-05 16:45:00');
