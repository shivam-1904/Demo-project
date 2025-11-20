-- Create database if not exists (run this manually or via script)
-- CREATE DATABASE eventdb;
-- GO
-- USE eventdb;
-- GO

-- Orders table
CREATE TABLE orders (
    id NVARCHAR(255) PRIMARY KEY,
    user_id NVARCHAR(255) NOT NULL,
    product_id NVARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    status NVARCHAR(50) NOT NULL,
    total_amount DECIMAL(18, 2) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT GETDATE(),
    updated_at DATETIME2 NOT NULL DEFAULT GETDATE()
);

-- Payments table
CREATE TABLE payments (
    id NVARCHAR(255) PRIMARY KEY,
    order_id NVARCHAR(255) NOT NULL,
    amount DECIMAL(18, 2) NOT NULL,
    status NVARCHAR(50) NOT NULL,
    payment_method NVARCHAR(50) NOT NULL,
    transaction_id NVARCHAR(255) NULL,
    created_at DATETIME2 NOT NULL DEFAULT GETDATE(),
    updated_at DATETIME2 NOT NULL DEFAULT GETDATE()
);

-- Inventory table
CREATE TABLE inventory (
    product_id NVARCHAR(255) PRIMARY KEY,
    quantity INT NOT NULL,
    updated_at DATETIME2 NOT NULL DEFAULT GETDATE()
);

-- Notifications table
CREATE TABLE notifications (
    id NVARCHAR(255) PRIMARY KEY,
    user_id NVARCHAR(255) NOT NULL,
    type NVARCHAR(50) NOT NULL,
    message NVARCHAR(MAX) NOT NULL,
    status NVARCHAR(50) NOT NULL,
    created_at DATETIME2 NOT NULL DEFAULT GETDATE()
);

-- Create indexes
CREATE INDEX idx_orders_user_id ON orders(user_id);
CREATE INDEX idx_orders_created_at ON orders(created_at);
CREATE INDEX idx_payments_order_id ON payments(order_id);
CREATE INDEX idx_payments_created_at ON payments(created_at);
CREATE INDEX idx_notifications_user_id ON notifications(user_id);
CREATE INDEX idx_notifications_created_at ON notifications(created_at);

